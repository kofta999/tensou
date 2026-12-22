mod background;
mod callbacks;
pub mod state;
pub mod views;

use crate::state::{
    ConfigChange, ConsentRegistry, GuiConsentHandler, GuiEvent, GuiTransferObserver,
};
pub use state::{GuiDevice, GuiTransfer};
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{Arc, Mutex},
};
use tensou_core::{config::Config, discovery::DiscoveryEvent};
use tensou_core::{
    discovery::{self},
    net::ReceiverDaemon,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
pub use views::run_gui;

pub fn run() -> anyhow::Result<()> {
    println!("Launching Tensou GUI...");
    let config = match Config::load_or_create() {
        Ok(config) => config,
        Err(e) => {
            tracing::error!("{e:#}");
            rfd::MessageDialog::new()
                .set_title("Tensou configuration error")
                .set_level(rfd::MessageLevel::Error)
                .set_description(format!("{e:#}"))
                .show();
            return Err(e);
        }
    };
    tensou_core::init_transport(config.transport_config.clone());
    let device_uuid = config.device_uuid.clone();

    // For detecting devices
    let (tx, devices_rx) = mpsc::channel::<DiscoveryEvent>(10);
    tokio::spawn(async move {
        let _ = discovery::scan_for_receivers(tx, &device_uuid).await;
    });

    // Create channels for GUI events
    let (event_tx, event_rx) = mpsc::unbounded_channel::<GuiEvent>();

    let consent_registry = Arc::new(ConsentRegistry {
        pending: Mutex::new(HashMap::new()),
    });

    let daemon_event_tx = event_tx.clone();
    let daemon_consent_registry = consent_registry.clone();
    let config_mutex = Arc::new(Mutex::new(config));
    let config_clone = config_mutex.clone();

    let (control_tx, mut control_rx) = mpsc::channel::<ConfigChange>(16);

    tokio::spawn(async move {
        loop {
            let (port, target_dir) = {
                let config = config_clone.lock().unwrap();
                (config.listen_port, config.target_dir.clone())
            };
            let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)), port);

            let daemon = match ReceiverDaemon::new(bind_addr, config_clone.clone()) {
                Ok(daemon) => {
                    let _ = daemon_event_tx.send(GuiEvent::ReceiverStatus {
                        message: format!("Listening on UDP port {port}"),
                        is_error: false,
                    });
                    daemon
                }
                Err(e) => {
                    tracing::error!("Failed to start receiver on UDP port {port}: {e}");
                    let message = format!("Receiver failed to start on UDP port {port}: {e}");
                    let _ = daemon_event_tx.send(GuiEvent::ReceiverError(message));

                    // Keep the GUI running and wait for a config change that may fix startup.
                    loop {
                        match control_rx.recv().await {
                            Some(ConfigChange::RestartReceiver) => {
                                let _ = daemon_event_tx.send(GuiEvent::ReceiverStatus {
                                    message: "Restarting receiver...".to_string(),
                                    is_error: false,
                                });
                                break;
                            }
                            Some(ConfigChange::ReloadDiscovery) => continue,
                            None => return,
                        }
                    }
                    continue;
                }
            };

            let observer = Arc::new(GuiTransferObserver {
                tx: daemon_event_tx.clone(),
                is_sender: false,
                target_dir,
            });

            let consent_handler = Arc::new(GuiConsentHandler {
                registry: daemon_consent_registry.clone(),
                event_tx: daemon_event_tx.clone(),
            });

            let cancel_token = CancellationToken::new();
            let (reload_tx, reload_rx) = mpsc::channel::<()>(1);
            let daemon_fut = daemon.run(consent_handler, observer, cancel_token.clone(), reload_rx);
            tokio::pin!(daemon_fut);

            let mut restart = false;
            loop {
                tokio::select! {
                    _ = &mut daemon_fut => break,
                    maybe_change = control_rx.recv() => {
                        match maybe_change {
                            Some(ConfigChange::ReloadDiscovery) => {
                                let _ = reload_tx.try_send(());
                            }
                            Some(ConfigChange::RestartReceiver) => {
                                let _ = daemon_event_tx.send(GuiEvent::ReceiverStatus {
                                    message: "Restarting receiver...".to_string(),
                                    is_error: false,
                                });
                                cancel_token.cancel();
                                (&mut daemon_fut).await;
                                restart = true;
                                break;
                            }
                            None => {
                                cancel_token.cancel();
                                (&mut daemon_fut).await;
                                return;
                            }
                        }
                    }
                }
            }

            if !restart {
                break;
            }
        }
    });

    crate::run_gui(
        devices_rx,
        event_tx,
        event_rx,
        consent_registry,
        config_mutex,
        control_tx,
    )?;

    Ok(())
}
