use crate::{
    config::Config,
    discovery,
    net::{
        error,
        recv::{
            pending::{AcceptOptions, AcceptResult, PendingTransfer},
            session::Receiver,
        },
    },
    protocol::{
        TransferConsentHandler, TransferError, TransferObserver, TransferRequest, TransferState,
    },
};
use mdns_sd::ServiceDaemon;
use quinn::{Endpoint, ServerConfig, TransportConfig};
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::task::JoinSet;
use tokio::time::{Duration, timeout};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

// Server listener
pub struct ReceiverDaemon {
    endpoint: quinn::Endpoint,
    config: Arc<Mutex<Config>>,
    _discovery_daemon: Arc<Mutex<Option<ServiceDaemon>>>,
}

#[derive(Default)]
struct ConsentRegistry {
    transfer_ids: Mutex<HashSet<Uuid>>,
    unique_mappings: Mutex<HashMap<Uuid, HashMap<String, String>>>,
}

impl ConsentRegistry {
    fn contains(&self, transfer_id: Uuid) -> bool {
        self.transfer_ids.lock().unwrap().contains(&transfer_id)
    }

    fn insert(&self, transfer_id: Uuid) {
        self.transfer_ids.lock().unwrap().insert(transfer_id);
    }

    fn get_unique_mappings(&self, transfer_id: Uuid) -> Option<HashMap<String, String>> {
        self.unique_mappings
            .lock()
            .unwrap()
            .get(&transfer_id)
            .cloned()
    }

    fn set_unique_mappings(&self, transfer_id: Uuid, mappings: HashMap<String, String>) {
        self.unique_mappings
            .lock()
            .unwrap()
            .insert(transfer_id, mappings);
    }

    fn remove(&self, transfer_id: Uuid) {
        self.transfer_ids.lock().unwrap().remove(&transfer_id);
        self.unique_mappings.lock().unwrap().remove(&transfer_id);
    }
}

impl ReceiverDaemon {
    pub fn new(bind_addr: SocketAddr, config: Arc<Mutex<Config>>) -> anyhow::Result<Self> {
        Self::new_with_discovery(bind_addr, config, true)
    }

    pub fn new_without_discovery(
        bind_addr: SocketAddr,
        config: Arc<Mutex<Config>>,
    ) -> anyhow::Result<Self> {
        Self::new_with_discovery(bind_addr, config, false)
    }

    fn new_with_discovery(
        bind_addr: SocketAddr,
        config: Arc<Mutex<Config>>,
        enable_discovery: bool,
    ) -> anyhow::Result<Self> {
        let server_config = Self::configure_server()?;
        let endpoint = Endpoint::server(server_config, bind_addr)?;
        let discovery_daemon = if enable_discovery {
            let config = config.lock().unwrap();
            Some(discovery::register_service(&config)?)
        } else {
            None
        };

        Ok(Self {
            endpoint,
            config,
            _discovery_daemon: Arc::new(Mutex::new(discovery_daemon)),
        })
    }

    pub fn local_addr(&self) -> anyhow::Result<SocketAddr> {
        Ok(self.endpoint.local_addr()?)
    }

    pub async fn run(
        &self,
        consent: Arc<dyn TransferConsentHandler>,
        observer: Arc<dyn TransferObserver>,
        parent_cancel_token: CancellationToken,
        mut reload_rx: tokio::sync::mpsc::Receiver<()>,
    ) {
        let mut active_transfers: JoinSet<anyhow::Result<()>> = JoinSet::new();
        let consented_transfers: Arc<ConsentRegistry> = Default::default();

        loop {
            tokio::select! {
                _ = parent_cancel_token.cancelled() =>  {
                    break;
                }

                Some(()) = reload_rx.recv() => {
                    let mut guard = self._discovery_daemon.lock().unwrap();
                    if guard.is_some() {
                        tracing::info!("Config update detected, reloading mDNS service...");
                        let config = self.config.lock().unwrap().clone();
                        if let Ok(new_daemon) = discovery::register_service(&config) {
                            *guard = Some(new_daemon);
                        }
                    }
                }

                incoming = self.endpoint.accept() => {
                    let Some(incoming) = incoming else { break };
                    self.handle_connection(incoming, observer.clone(), consent.clone(), &parent_cancel_token, &mut active_transfers, consented_transfers.clone());
            }}
        }

        tracing::info!("Waiting for active transfers to safely flush to disk...");
        while let Some(res) = active_transfers.join_next().await {
            if let Err(e) = res {
                tracing::error!("Transfer handler task panicked: {e:?}");
            }
        }
    }

    async fn accept_connection(
        incoming: quinn::Incoming,
    ) -> Result<quinn::Connection, anyhow::Error> {
        match timeout(
            Duration::from_secs(crate::transport().quic_establish_conn_timeout_secs),
            incoming,
        )
        .await
        {
            Ok(Ok(conn)) => Ok(conn),
            Ok(Err(e)) => {
                tracing::error!("Quinn connection establishment failed: {e}");
                anyhow::bail!("Quinn connection establishment failed: {e}")
            }
            Err(_) => {
                tracing::warn!("Connection handshake timed out.");
                anyhow::bail!("Connection handshake timed out.")
            }
        }
    }

    async fn read_transfer_request(
        connection: &quinn::Connection,
    ) -> Result<PendingTransfer, anyhow::Error> {
        match timeout(
            Duration::from_secs(crate::transport().quic_request_read_timeout_secs),
            PendingTransfer::read_request(connection.clone()),
        )
        .await
        {
            Ok(Ok(pending)) => Ok(pending),
            Ok(Err(e)) => {
                tracing::error!("Handshake manifest read failed! {e}");
                anyhow::bail!("Handshake manifest read failed! {e}")
            }
            Err(_) => {
                let peer = connection.remote_address();
                tracing::warn!("Timed out waiting for manifest from {peer}");
                anyhow::bail!("Timed out waiting for manifest from {peer}")
            }
        }
    }

    async fn resolve_consent(
        config: &Arc<Mutex<Config>>,
        req: &TransferRequest,
        consented_transfers: &ConsentRegistry,
        consent: &Arc<dyn TransferConsentHandler>,
        peer: &SocketAddr,
    ) -> bool {
        let auto_accept = {
            let config = config.lock().unwrap();
            config.auto_accept
        };

        let already_consented = consented_transfers.contains(req.transfer_id);

        if auto_accept || already_consented {
            true
        } else {
            consent
                .request_consent(*peer, &req.sender, req.payload.job_name())
                .await
        }
    }

    async fn run_receive_session(
        observer: &Arc<dyn TransferObserver>,
        receiver: Receiver,
        transfer_id: Uuid,
        connection: &quinn::Connection,
        peer: &SocketAddr,
        user_cancel_token: CancellationToken,
        work_cancel_token: CancellationToken,
    ) -> bool {
        observer.on_transfer_started(
            transfer_id,
            *peer,
            receiver.total_full_size,
            receiver.total_full_size.saturating_sub(receiver.total_size),
            &receiver.job_name,
            receiver.total_files,
            receiver.files_done,
            user_cancel_token.clone(),
        );

        tokio::select! {
            _ = user_cancel_token.cancelled() => {
                let state = TransferState::Errored(TransferError::Cancelled);
                connection.close(state.to_code().into(), b"");
                observer.on_transfer_finished(transfer_id, state);
                false
            }

            res = receiver.process_chunks(work_cancel_token.clone(), observer) => {
                match res {
                    Ok(_) => {
                        observer.on_transfer_finished(transfer_id, TransferState::Completed);
                        true
                    }
                    Err(e) => {
                        tracing::error!("Transfer chunk processing error: {e}");
                        let state = error::resolve_transfer_state(
                            connection,
                            &e,
                            Duration::from_millis(crate::transport().connection_closed_check_timeout_ms)).await;
                        observer.on_transfer_finished(transfer_id, state);
                        false
                    }
                }
            }
        }
    }

    fn handle_connection(
        &self,
        incoming: quinn::Incoming,
        observer: Arc<dyn TransferObserver>,
        consent: Arc<dyn TransferConsentHandler>,
        parent_cancel_token: &CancellationToken,
        active_transfers: &mut JoinSet<anyhow::Result<()>>,
        consented_transfers: Arc<ConsentRegistry>,
    ) {
        let target_dir_clone = {
            let config = self.config.lock().unwrap();
            config.target_dir.clone()
        };
        let observer_clone = observer.clone();
        // user_cancel_token: given to the GUI/observer — only cancelled by the user explicitly.
        let user_cancel_token = parent_cancel_token.child_token();
        // work_cancel_token: child of user_cancel_token, passed into disk writers.
        // TODO: theres not point of it if this works It is cancelled only by user cancellation; internal failures surface as
        // typed errors instead of cancelling the shared token.
        let work_cancel_token = user_cancel_token.child_token();
        let config_clone = self.config.clone();

        while let Some(res) = active_transfers.try_join_next() {
            if let Err(e) = res {
                tracing::error!("Transfer handler task panicked: {e:?}");
            }
        }

        let handler = async move {
            let connection = Self::accept_connection(incoming).await?;
            let peer = connection.remote_address();

            let pending = Self::read_transfer_request(&connection).await?;
            let is_resume = consented_transfers.contains(pending.request.transfer_id);
            let is_accepted = Self::resolve_consent(
                &config_clone,
                &pending.request,
                &consented_transfers,
                &consent,
                &peer,
            )
            .await;

            if is_accepted {
                let mode = {
                    let config = config_clone.lock().unwrap();
                    config.transfer_mode
                };
                let transfer_id = pending.request.transfer_id;

                let existing_unique_mappings = consented_transfers.get_unique_mappings(transfer_id);
                consented_transfers.insert(transfer_id);

                match pending
                    .accept(
                        &target_dir_clone,
                        observer_clone.clone(),
                        transfer_id,
                        work_cancel_token.clone(),
                        AcceptOptions {
                            mode,
                            is_resume,
                            existing_unique_mappings,
                        },
                    )
                    .await
                {
                    Ok(AcceptResult::File(mut receiver)) => {
                        let mappings = std::mem::take(&mut receiver.unique_mappings);
                        consented_transfers.set_unique_mappings(transfer_id, mappings);
                        let completed = Self::run_receive_session(
                            &observer,
                            receiver,
                            transfer_id,
                            &connection,
                            &peer,
                            user_cancel_token,
                            work_cancel_token,
                        )
                        .await;
                        if completed {
                            consented_transfers.remove(transfer_id);
                        }
                    }
                    Ok(AcceptResult::Text) => {
                        observer_clone.on_transfer_finished(transfer_id, TransferState::Completed);
                        let _ = connection.closed().await;
                        consented_transfers.remove(transfer_id);
                    }
                    Err(e) => {
                        let state = error::resolve_transfer_state(
                            &connection,
                            &e,
                            Duration::from_millis(
                                crate::transport().connection_closed_check_timeout_ms,
                            ),
                        )
                        .await;
                        observer_clone.on_transfer_finished(transfer_id, state);
                        consented_transfers.remove(transfer_id);
                    }
                }
            } else {
                tracing::info!("Transfer from {} was rejected.", peer);
                pending.reject().await?;
            }

            anyhow::Ok(())
        };

        active_transfers.spawn(handler);
    }

    fn configure_server() -> anyhow::Result<ServerConfig> {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
        let cert_der = CertificateDer::from(cert.cert);
        let priv_key = PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der());

        let mut transport_config = TransportConfig::default();
        let tc = crate::transport();
        transport_config.max_concurrent_uni_streams(tc.max_concurrent_streams.into());
        transport_config.stream_receive_window(tc.quic_stream_receive_window.into());
        transport_config.receive_window(tc.quic_receive_window.into());
        transport_config.max_idle_timeout(Some(quinn::IdleTimeout::try_from(
            Duration::from_secs(tc.quic_idle_timeout_secs),
        )?));
        transport_config
            .keep_alive_interval(Some(Duration::from_secs(tc.quic_keep_alive_interval_secs)));

        let mut server_config =
            ServerConfig::with_single_cert(vec![cert_der.clone()], priv_key.into())?;
        server_config.transport = Arc::new(transport_config);

        Ok(server_config)
    }
}
