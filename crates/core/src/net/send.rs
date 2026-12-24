use crate::{
    ChunkIndex, FileId,
    disk::{SendSession, SmallFileSendTask},
    net::{classify_transfer_state, connection_manager::ConnectionManager},
    protocol::{
        self, Manifest, Metadata, SenderInfo, State, TransferError, TransferObserver,
        TransferPayload, TransferRequest, TransferState, wire,
    },
};
use std::{
    collections::HashMap,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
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
        let recv = Self::send_request_and_read_acceptance(&connection_manager, &request).await?;

        let Some(sessions) = sessions else {
            return Ok(None);
        };

        let Some(small_files_paths) = small_files_paths else {
            return Ok(None);
        };

        tracing::info!("Transfer accepted. Reading remote states...");
        let (remote_large_file_states, remote_small_files_state) =
            Self::read_remote_states(recv).await?;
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

    pub fn get_files_done(&self) -> u64 {
        let large_done = self
            .sessions
            .iter()
            .filter(|(file_id, _)| {
                self.remote_large_file_states
                    .get(file_id)
                    .is_some_and(|state| state.0.all())
            })
            .count() as u64;
        let small_done =
            if let TransferPayload::Files(Manifest { small_files, .. }) = &self.request.payload {
                small_files
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| {
                        self.remote_small_files_state
                            .0
                            .get(*index)
                            .is_some_and(|done| *done)
                    })
                    .count() as u64
            } else {
                0
            };
        large_done + small_done
    }

    pub fn get_bytes_done(&self) -> u64 {
        self.get_total_bytes()
            .saturating_sub(self.get_remaining_bytes())
    }

    pub fn get_connection(&self) -> quinn::Connection {
        self.connection_manager.connection()
    }

    pub fn close_with_state(&self, state: &TransferState) {
        self.connection_manager.close_with(state.to_code(), b"");
    }

    pub fn close_successfully(&self) {
        self.connection_manager
            .close_with(TransferState::Completed.to_code(), b"");
    }

    fn interrupted_state(is_paused: &Arc<AtomicBool>) -> TransferState {
        if is_paused.load(std::sync::atomic::Ordering::Relaxed) {
            tracing::info!("Sender: transfer paused");
            TransferState::Paused
        } else {
            tracing::info!("Sender: transfer cancelled");
            TransferState::Errored(TransferError::Cancelled)
        }
    }

    /// Sends the interruption state via a reliable stream reset before closing.
    ///
    /// A `CONNECTION_CLOSE` frame is treated as congestion-controlled while
    /// stream data is pending and is not retransmitted once `close()` stops
    /// the connection timers, so it can be dropped silently. A stream reset is
    /// retransmitted until acknowledged, giving the receiver a durable signal
    /// even when the close frame is later lost.
    async fn close_interrupted_transfer(
        &self,
        state: &TransferState,
        held_small_stream: Option<quinn::SendStream>,
    ) {
        if let Some(mut stream) = held_small_stream
            && stream.reset(state.to_code().into()).is_ok()
        {
            // Wait until the peer has observed the reset (or stopped the
            // stream itself) so the close frame no longer races pending data.
            if tokio::time::timeout(Duration::from_secs(5), stream.stopped())
                .await
                .is_err()
            {
                tracing::debug!("Sender: timed out waiting for reset acknowledgement");
            }
        }
        self.close_with_state(state);
    }

    async fn transfer_once(
        &mut self,
        observer: &Arc<dyn TransferObserver>,
        is_paused: &Arc<AtomicBool>,
        held_small_stream: &mut Option<quinn::SendStream>,
    ) -> anyhow::Result<()> {
        let small_done = Arc::new(AtomicBool::new(false));
        let small_stream = self.open_small_stream().await?;
        let small_done_c = small_done.clone();
        let cancel_token = self.cancel_token.clone();
        let transfer_id = self.transfer_id;
        let observer_c = observer.clone();
        let task_list = self.flatten();
        tracing::info!(
            "Sender: flatten() returned {} chunks to transfer",
            task_list.len()
        );

        let small_fut = async move {
            if let Some((stream, targets)) = small_stream {
                let (stream, finished) = Self::stream_small_files_on(
                    stream,
                    targets,
                    cancel_token,
                    transfer_id,
                    observer_c,
                )
                .await?;
                *held_small_stream = Some(stream);
                small_done_c.store(finished, std::sync::atomic::Ordering::Relaxed);
            } else {
                small_done_c.store(true, std::sync::atomic::Ordering::Relaxed);
            }
            anyhow::Ok(())
        };

        let large_fut = self.stream_chunks(task_list, observer, is_paused);
        let res = tokio::try_join!(small_fut, large_fut);

        if small_done.load(std::sync::atomic::Ordering::Relaxed) {
            self.is_small_files_done = true;
        }

        res?;
        Ok(())
    }

    /// Outer loop: stream chunks, reconnect on connection loss, re-derive remaining work.
    ///
    /// Returns the terminal [`TransferState`] for pause, cancellation, and
    /// receiver-reported completion. Local failures are returned as errors.
    pub async fn process_chunks(
        &mut self,
        observer: Arc<dyn TransferObserver>,
        is_paused: Arc<AtomicBool>,
    ) -> anyhow::Result<TransferState> {
        tracing::info!("Sender: starting process_chunks loop");
        loop {
            tracing::info!("Sender: starting concurrent small + large transfer");
            // Keep the small-file stream alive so an interrupted transfer can
            // reset it with the terminal state before closing the connection.
            let mut held_small_stream = None;

            match self
                .transfer_once(&observer, &is_paused, &mut held_small_stream)
                .await
            {
                Ok(()) if self.cancel_token.is_cancelled() => {
                    let state = Self::interrupted_state(&is_paused);
                    self.close_interrupted_transfer(&state, held_small_stream)
                        .await;
                    return Ok(state);
                }
                Ok(()) => {
                    if let Some(mut stream) = held_small_stream.take()
                        && let Err(e) = stream.finish()
                    {
                        tracing::warn!("Sender: failed to finish small-file stream: {e}");
                    }
                    tracing::info!("Sender: stream_chunks completed successfully, breaking loop");
                    break;
                }
                Err(e) if self.cancel_token.is_cancelled() => {
                    tracing::debug!("Sender: interrupted by cancellation: {e:?}");
                    let state = Self::interrupted_state(&is_paused);
                    self.close_interrupted_transfer(&state, held_small_stream)
                        .await;
                    return Ok(state);
                }
                Err(e)
                    if matches!(
                        classify_transfer_state(&e),
                        TransferState::Errored(TransferError::ConnectionLoss)
                            | TransferState::Completed
                    ) =>
                {
                    tracing::warn!(
                        "Sender: connection error encountered: {:?}. Attempting reconnect...",
                        e
                    );
                    if let Err(reconnect_err) = self.reconnect_and_resync(&observer).await {
                        if self.cancel_token.is_cancelled() {
                            let state = Self::interrupted_state(&is_paused);
                            self.close_interrupted_transfer(&state, held_small_stream)
                                .await;
                            return Ok(state);
                        }
                        return Err(reconnect_err);
                    }
                }
                Err(e) => {
                    tracing::error!("Sender: fatal error in stream_chunks: {:?}", e);
                    return Err(e);
                }
            }
        }

        tracing::info!("Sender: waiting for receiver to close the connection");
        let close_reason = self.connection_manager.wait_until_closed().await;
        let state = match close_reason {
            quinn::ConnectionError::ApplicationClosed(app_close) => {
                let code = u64::from(app_close.error_code) as u32;
                TransferState::from_code(code)
                    .unwrap_or(TransferState::Errored(TransferError::ConnectionLoss))
            }
            _ => TransferState::Errored(TransferError::ConnectionLoss),
        };
        tracing::info!("Sender: process_chunks finished with state {state:?}");
        Ok(state)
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
    ) -> anyhow::Result<(quinn::SendStream, bool)> {
        let (tx, rx) = tokio::sync::mpsc::channel::<anyhow::Result<SmallFileSendTask>>(
            crate::transport().small_file_channel_capacity,
        );
        crate::disk::spawn_parallel_small_file_readers(targets, cancel_token.clone(), tx);

        let finished = Self::write_small_files_to_stream(
            &mut sender,
            rx,
            &cancel_token,
            &observer,
            transfer_id,
        )
        .await?;

        Ok((sender, finished))
    }

    /// Inner dispatch: sends chunk count header, then slides a fixed-size JoinSet window.
    async fn stream_chunks(
        &self,
        tasks: Vec<(FileId, ChunkIndex)>,
        observer: &Arc<dyn TransferObserver>,
        is_paused: &Arc<AtomicBool>,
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

        let mut remaining_by_file: HashMap<FileId, usize> = HashMap::new();
        for (file_id, _) in &tasks {
            *remaining_by_file.entry(*file_id).or_default() += 1;
        }

        let mut tasks = tasks.into_iter();
        let mut in_flight = JoinSet::new();

        // Fill initial window
        for _ in 0..crate::transport().max_concurrent_streams {
            if self.cancel_token.is_cancelled() {
                break;
            }
            if let Some((fid, cid)) = tasks.next() {
                self.spawn_chunk(&mut in_flight, fid, cid, observer, is_paused.clone());
            }
        }

        // Slide: as each completes, spawn its replacement. Once paused or
        // cancelled, stop scheduling new chunks but wait for in-flight sends
        // to finish cleanly instead of aborting them mid-stream.
        while let Some(result) = in_flight.join_next().await {
            let sent_file_id = result??;
            if let Some(file_id) = sent_file_id
                && let Some(remaining) = remaining_by_file.get_mut(&file_id)
            {
                *remaining = remaining.saturating_sub(1);
                if *remaining == 0
                    && let Some(session) = self.sessions.get(&file_id)
                {
                    let metadata = session.get_metadata();
                    observer.on_file_complete(self.transfer_id, &metadata.relative_path);
                }
            }
            if self.cancel_token.is_cancelled() {
                continue;
            }
            if let Some((fid, cid)) = tasks.next() {
                self.spawn_chunk(&mut in_flight, fid, cid, observer, is_paused.clone());
            }
        }

        Ok(())
    }

    /// Clones Arc'd/Copy data and spawns a single chunk send task.
    fn spawn_chunk(
        &self,
        join_set: &mut JoinSet<anyhow::Result<Option<FileId>>>,
        file_id: FileId,
        chunk_id: ChunkIndex,
        observer: &Arc<dyn TransferObserver>,
        is_paused: Arc<AtomicBool>,
    ) {
        let conn = self.connection_manager.connection();
        let session = self.sessions[&file_id].clone();
        let observer = observer.clone();
        let transfer_id = self.transfer_id;
        let cancel = self.cancel_token.clone();

        join_set.spawn(async move {
            if cancel.is_cancelled() {
                return Ok(None);
            }

            let send = Self::send_chunk(&conn, &session, transfer_id, chunk_id, &observer);
            tokio::pin!(send);

            tokio::select! {
                result = &mut send => result.map(|()| Some(file_id)),
                _ = cancel.cancelled() => {
                    if is_paused.load(std::sync::atomic::Ordering::Relaxed) {
                        // Pausing should let the in-flight chunk finish cleanly.
                        send.await.map(|()| Some(file_id))
                    } else {
                        Ok(None)
                    }
                }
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

        wire::send_large_file(&mut stream, &header, &buf).await?;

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

    async fn send_request_and_read_acceptance(
        connection_manager: &ConnectionManager,
        request: &TransferRequest,
    ) -> anyhow::Result<quinn::RecvStream> {
        let (mut send, mut recv) = connection_manager.open_bi().await?;
        let buf = rmp_serde::to_vec(request)?;
        tracing::debug!("Sending manifest metadata...");
        send.write_all(&buf).await?;
        send.finish()?;

        tracing::debug!("Waiting for transfer consent response...");
        let is_accepted = match recv.read_u8().await {
            Ok(val) => val,
            Err(e) => {
                if let Some(quinn::ConnectionError::ApplicationClosed(app_close)) =
                    connection_manager.close_reason()
                {
                    let reason = String::from_utf8_lossy(&app_close.reason);
                    if reason.trim().is_empty() {
                        tracing::warn!("Transfer request rejected by remote.");
                        anyhow::bail!("The receiver rejected your transfer request.");
                    }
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

        Ok(recv)
    }

    async fn read_remote_states(
        mut recv: quinn::RecvStream,
    ) -> anyhow::Result<(HashMap<FileId, State>, State)> {
        let buf = recv
            .read_to_end(crate::transport().max_request_size)
            .await?;
        Ok(rmp_serde::from_slice(&buf)?)
    }

    /// Re-sends the stored TransferRequest (same UUID) and reads fresh bitvec from receiver.
    async fn resend_manifest(&self) -> anyhow::Result<(HashMap<FileId, State>, State)> {
        let recv =
            Self::send_request_and_read_acceptance(&self.connection_manager, &self.request).await?;
        Self::read_remote_states(recv).await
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
        cancel_token: &CancellationToken,
        observer: &Arc<dyn TransferObserver>,
        transfer_id: Uuid,
    ) -> anyhow::Result<bool> {
        while let Some(res) = rx.recv().await {
            let task = res?;
            let file_name = task.metadata.relative_path.as_str();

            wire::send_small_file(sender, task.metadata.file_id, &task.data).await?;

            observer.on_file_complete(transfer_id, file_name);
            observer.on_chunk_transferred(transfer_id, task.metadata.size);
        }
        if cancel_token.is_cancelled() {
            return Ok(false);
        }
        // Keep the stream open until the full transfer completes. It doubles as
        // a control stream whose reset carries durable pause/cancel state to
        // the receiver even when interruption happens during the large-file
        // phase.
        Ok(true)
    }
}
