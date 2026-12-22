use crate::GuiTransfer;
use crate::background::show_toast;
use crate::state::ConfigChange;
use crate::state::ConsentRegistry;
use crate::state::GuiEvent;
use crate::state::TransferStatus;
use crate::views::AppData;
use crate::views::Logic;
use crate::views::MainWindow;
use crate::views::ToastType;
use slint::ComponentHandle;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tensou_core::config::Config;
use tensou_core::net;
use tensou_core::protocol::{SenderInfo, TransferError, TransferMode};
use tensou_core::util::generate_job_name;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

fn parse_target_addr(input: &str) -> Option<SocketAddr> {
    let input = input.trim();
    if input.is_empty() {
        return None;
    }

    let addr = if let Ok(addr) = input.parse::<SocketAddr>() {
        addr
    } else {
        let ip: IpAddr = input.parse().ok()?;
        SocketAddr::new(ip, tensou_core::SERVER_PORT)
    };

    (addr.port() != 0).then_some(addr)
}

fn parse_device_addr(ip: &str, port: i32) -> Option<SocketAddr> {
    let port = u16::try_from(port).ok().filter(|port| *port != 0)?;
    let ip: IpAddr = ip.parse().ok()?;
    Some(SocketAddr::new(ip, port))
}

pub fn setup(
    main_window: &MainWindow,
    event_tx: mpsc::UnboundedSender<GuiEvent>,
    consent_registry: Arc<ConsentRegistry>,
    config: Arc<Mutex<Config>>,
    local_transfers: Arc<Mutex<Vec<GuiTransfer>>>,
    local_completed_transfers: Arc<Mutex<Vec<GuiTransfer>>>,
    control_tx: mpsc::Sender<ConfigChange>,
) {
    let direct_ip = Arc::new(std::sync::Mutex::new(String::new()));

    // Direct Connect changes
    main_window.global::<Logic>().on_direct_ip_changed({
        let direct_ip = direct_ip.clone();
        move |text| {
            *direct_ip.lock().unwrap() = text.to_string();
        }
    });

    main_window
        .global::<Logic>()
        .on_validate_direct_ip(|ip| parse_target_addr(&ip).is_some());

    main_window.global::<Logic>().on_show_error({
        let main_window_weak = main_window.as_weak();
        move |message| {
            show_toast(
                main_window_weak.clone(),
                message.to_string(),
                ToastType::Error,
            );
        }
    });

    // Direct Send File
    main_window.global::<Logic>().on_direct_send_file({
        let event_tx = event_tx.clone();
        let config = config.clone();
        let main_window_weak = main_window.as_weak();
        move |ip_str| {
            let Some(target_addr) = parse_target_addr(&ip_str) else {
                show_toast(
                    main_window_weak.clone(),
                    "Invalid target IP address. Use an IP like 192.168.1.100 or 192.168.1.100:6967.".to_string(),
                    ToastType::Error,
                );
                return;
            };
            if let Some(path) = rfd::FileDialog::new()
                .set_title("Select File to Send")
                .pick_files()
                .filter(|paths| !paths.is_empty())
            {
                let sender_info = SenderInfo::from(&*config.lock().unwrap());
                send_file_background(event_tx.clone(), target_addr, sender_info, path, None, None);
            }
        }
    });

    // Direct Send Folder
    main_window.global::<Logic>().on_direct_send_folder({
        let event_tx = event_tx.clone();
        let config = config.clone();
        let main_window_weak = main_window.as_weak();
        move |ip_str| {
            let Some(target_addr) = parse_target_addr(&ip_str) else {
                show_toast(
                    main_window_weak.clone(),
                    "Invalid target IP address. Use an IP like 192.168.1.100 or 192.168.1.100:6967.".to_string(),
                    ToastType::Error,
                );
                return;
            };
            if let Some(path) = rfd::FileDialog::new()
                .set_title("Select Folder to Send")
                .pick_folders()
                .filter(|paths| !paths.is_empty())
            {
                let sender_info = SenderInfo::from(&*config.lock().unwrap());
                send_file_background(event_tx.clone(), target_addr, sender_info, path, None, None);
            }
        }
    });

    // Device Send File
    main_window.global::<Logic>().on_device_send_file({
        let event_tx = event_tx.clone();
        let config = config.clone();
        let main_window_weak = main_window.as_weak();
        move |dev| {
            let Some(target_addr) = parse_device_addr(&dev.ip, dev.port) else {
                show_toast(
                    main_window_weak.clone(),
                    "This device has an invalid address. Wait for it to be rediscovered."
                        .to_string(),
                    ToastType::Error,
                );
                return;
            };
            if let Some(path) = rfd::FileDialog::new()
                .set_title("Select File to Send")
                .pick_files()
                .filter(|paths| !paths.is_empty())
            {
                let sender_info = SenderInfo::from(&*config.lock().unwrap());
                send_file_background(event_tx.clone(), target_addr, sender_info, path, None, None);
            }
        }
    });

    // Device Send Folder
    main_window.global::<Logic>().on_device_send_folder({
        let event_tx = event_tx.clone();
        let config = config.clone();
        let main_window_weak = main_window.as_weak();
        move |dev| {
            let Some(target_addr) = parse_device_addr(&dev.ip, dev.port) else {
                show_toast(
                    main_window_weak.clone(),
                    "This device has an invalid address. Wait for it to be rediscovered."
                        .to_string(),
                    ToastType::Error,
                );
                return;
            };
            if let Some(path) = rfd::FileDialog::new()
                .set_title("Select Folder to Send")
                .pick_folders()
                .filter(|paths| !paths.is_empty())
            {
                let sender_info = SenderInfo::from(&*config.lock().unwrap());
                send_file_background(event_tx.clone(), target_addr, sender_info, path, None, None);
            }
        }
    });

    // Change Download Directory
    main_window.global::<Logic>().on_change_download_dir({
        let main_window_weak = main_window.as_weak();
        let config = config.clone();
        move || {
            if let Some(path) = rfd::FileDialog::new()
                .set_title("Select Download Directory")
                .pick_folder()
            {
                let save_result = {
                    let mut cfg = config.lock().unwrap();
                    let previous = cfg.target_dir.clone();
                    cfg.target_dir = path.clone();
                    match cfg.save() {
                        Ok(()) => Ok(()),
                        Err(e) => {
                            cfg.target_dir = previous;
                            Err(e)
                        }
                    }
                };
                if let Err(e) = save_result {
                    tracing::error!("Failed to save config: {e}");
                    show_toast(
                        main_window_weak.clone(),
                        format!("Failed to save download location: {e}"),
                        ToastType::Error,
                    );
                    return;
                }
                if let Some(ui) = main_window_weak.upgrade() {
                    ui.global::<AppData>()
                        .set_download_dir(path.to_string_lossy().to_string().into());
                }
            }
        }
    });

    // Update Display Name (debounced to avoid disk writes / mDNS churn per keystroke)
    main_window.global::<Logic>().on_update_display_name({
        let config = config.clone();
        let control_tx = control_tx.clone();
        let main_window_weak = main_window.as_weak();
        let last_saved_name = Arc::new(Mutex::new(config.lock().unwrap().display_name.clone()));
        let generation_counter = Arc::new(AtomicU64::new(0));
        move |name| {
            let name = name.to_string();
            let generation = generation_counter.fetch_add(1, Ordering::Relaxed) + 1;
            config.lock().unwrap().display_name = name.clone();

            let config = config.clone();
            let control_tx = control_tx.clone();
            let main_window_weak = main_window_weak.clone();
            let last_saved_name = last_saved_name.clone();
            let generation_counter = generation_counter.clone();

            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(400)).await;
                if generation_counter.load(Ordering::Relaxed) != generation {
                    return;
                }

                let save_result = {
                    let cfg = config.lock().unwrap();
                    if generation_counter.load(Ordering::Relaxed) != generation {
                        return;
                    }
                    cfg.save()
                };

                if let Err(e) = save_result {
                    tracing::error!("Failed to save config: {e}");
                    if generation_counter.load(Ordering::Relaxed) == generation {
                        let previous = last_saved_name.lock().unwrap().clone();
                        config.lock().unwrap().display_name = previous.clone();
                        if let Some(ui) = main_window_weak.upgrade() {
                            ui.global::<AppData>().set_display_name(previous.into());
                        }
                        show_toast(
                            main_window_weak.clone(),
                            format!("Failed to save display name: {e}"),
                            ToastType::Error,
                        );
                    }
                    return;
                }

                *last_saved_name.lock().unwrap() = name;
                if generation_counter.load(Ordering::Relaxed) == generation {
                    let _ = control_tx.try_send(ConfigChange::ReloadDiscovery);
                }
            });
        }
    });

    // Update Listening Port
    main_window.global::<Logic>().on_update_listen_port({
        let config = config.clone();
        let control_tx = control_tx.clone();
        let main_window_weak = main_window.as_weak();
        move |port_text| {
            let port = match port_text.trim().parse::<u16>() {
                Ok(port) if port > 0 => port,
                _ => {
                    let current = config.lock().unwrap().listen_port;
                    if let Some(ui) = main_window_weak.upgrade() {
                        ui.global::<AppData>()
                            .set_listen_port(current.to_string().into());
                    }
                    show_toast(
                        main_window_weak.clone(),
                        "Invalid port. Use a number between 1 and 65535.".to_string(),
                        ToastType::Error,
                    );
                    return;
                }
            };

            let (changed, save_result) = {
                let mut cfg = config.lock().unwrap();
                let previous = cfg.listen_port;
                let changed = previous != port;
                cfg.listen_port = port;
                let result = cfg.save();
                if result.is_err() {
                    cfg.listen_port = previous;
                }
                (changed, result)
            };

            if let Err(e) = save_result {
                tracing::error!("Failed to save config: {e}");
                let current = config.lock().unwrap().listen_port;
                if let Some(ui) = main_window_weak.upgrade() {
                    ui.global::<AppData>()
                        .set_listen_port(current.to_string().into());
                }
                show_toast(
                    main_window_weak.clone(),
                    format!("Failed to save config: {e}"),
                    ToastType::Error,
                );
                return;
            }

            if let Some(ui) = main_window_weak.upgrade() {
                ui.global::<AppData>()
                    .set_listen_port(port.to_string().into());
            }

            if changed {
                let _ = control_tx.try_send(ConfigChange::RestartReceiver);
                show_toast(
                    main_window_weak.clone(),
                    format!("Restarting receiver on UDP port {port}..."),
                    ToastType::Info,
                );
            }
        }
    });

    // Set Transfer Mode
    main_window.global::<Logic>().on_set_transfer_mode({
        let config = config.clone();
        let main_window_weak = main_window.as_weak();
        move |val| {
            let new_mode = match val {
                1 => TransferMode::Overwrite,
                2 => TransferMode::Sync,
                _ => TransferMode::Unique,
            };
            let (previous, save_result) = {
                let mut cfg = config.lock().unwrap();
                let previous = cfg.transfer_mode;
                cfg.transfer_mode = new_mode;
                let result = cfg.save();
                if result.is_err() {
                    cfg.transfer_mode = previous;
                }
                (previous, result)
            };

            if let Err(e) = save_result {
                tracing::error!("Failed to save config: {e}");
                let previous_index = match previous {
                    TransferMode::Unique => 0,
                    TransferMode::Overwrite => 1,
                    TransferMode::Sync => 2,
                };
                if let Some(ui) = main_window_weak.upgrade() {
                    ui.global::<AppData>().set_transfer_mode(previous_index);
                }
                show_toast(
                    main_window_weak.clone(),
                    format!("Failed to save transfer mode: {e}"),
                    ToastType::Error,
                );
            }
        }
    });

    // Toggle Auto Accept
    main_window.global::<Logic>().on_toggle_auto_accept({
        let config = config.clone();
        let main_window_weak = main_window.as_weak();
        move |val| {
            let (previous, save_result) = {
                let mut cfg = config.lock().unwrap();
                let previous = cfg.auto_accept;
                cfg.auto_accept = val;
                let result = cfg.save();
                if result.is_err() {
                    cfg.auto_accept = previous;
                }
                (previous, result)
            };

            if let Err(e) = save_result {
                tracing::error!("Failed to save config: {e}");
                if let Some(ui) = main_window_weak.upgrade() {
                    ui.global::<AppData>().set_auto_accept(previous);
                }
                show_toast(
                    main_window_weak.clone(),
                    format!("Failed to save auto-accept setting: {e}"),
                    ToastType::Error,
                );
            }
        }
    });

    // Consent Response
    main_window.global::<Logic>().on_consent_response({
        let consent_registry = consent_registry.clone();
        let main_window_weak = main_window.as_weak();
        move |transfer_id, accepted| {
            let transfer_id = Uuid::parse_str(&transfer_id).expect("Transfer ID must be a UUID");
            if accepted {
                consent_registry.accept(transfer_id);
            } else {
                consent_registry.reject(transfer_id);
            }
            if let Some(ui) = main_window_weak.upgrade() {
                ui.global::<AppData>().set_has_consent_request(false);
            }
        }
    });

    // Cancel Transfer
    let event_clone = event_tx.clone();
    let config_cancel_clone = config.clone();
    main_window.global::<Logic>().on_cancel_transfer({
        let local_transfers = local_transfers.clone();
        move |transfer_id| {
            tracing::info!("Cancel clicked for transfer: {}", transfer_id);
            let transfers = local_transfers.lock().unwrap();
            if let Some(transfer) = transfers.iter().find(|t| transfer_id == t.id) {
                let is_paused = transfer.status == TransferStatus::Paused;
                // Make sure a still-unwinding sender task reports a real
                // cancellation instead of reusing the pause reason.
                transfer
                    .is_paused
                    .store(false, std::sync::atomic::Ordering::Relaxed);
                transfer.cancel_token.cancel();

                let _ = event_clone.send(GuiEvent::TransferFailed {
                    transfer_id: transfer_id.to_string(),
                    error: TransferError::Cancelled,
                });

                if is_paused {
                    let target_addr = transfer.peer_addr;
                    let sender_info = SenderInfo::from(&*config_cancel_clone.lock().unwrap());
                    let transfer_uuid =
                        Uuid::parse_str(&transfer_id).expect("Must be a valid UUID");
                    let paths = transfer.original_paths.clone();
                    tokio::spawn(async move {
                        tracing::info!("Connecting to receiver to send cancel signal...");
                        if let Ok(Some(client)) = net::Sender::connect(
                            target_addr,
                            net::SendType::Files(&paths),
                            sender_info,
                            CancellationToken::new(),
                            transfer_uuid,
                        )
                        .await
                        {
                            client.close_with_error(&TransferError::Cancelled);
                        }
                    });
                }
            }
        }
    });

    // Pause Transfer
    let event_pause_tx = event_tx.clone();
    main_window.global::<Logic>().on_pause_transfer({
        let local_transfers = local_transfers.clone();
        move |transfer_id| {
            tracing::info!("Pause clicked for transfer: {}", transfer_id,);
            let mut transfers = local_transfers.lock().unwrap();
            if let Some(transfer) = transfers.iter_mut().find(|t| transfer_id == t.id) {
                // The sender task sends TransferPaused once in-flight chunks have
                // finished; until then keep the transfer in the Pausing state so
                // the UI does not offer Resume while progress is still moving.
                transfer.status = TransferStatus::Pausing;
                let _ = event_pause_tx.send(GuiEvent::TransferPausing {
                    transfer_id: transfer_id.to_string(),
                });
                transfer
                    .is_paused
                    .store(true, std::sync::atomic::Ordering::Relaxed);
                transfer.cancel_token.cancel();
            }
        }
    });

    // Resume Transfer
    let event_resume_clone = event_tx.clone();
    main_window.global::<Logic>().on_resume_transfer({
        let local_transfers = local_transfers.clone();
        let config = config.clone();
        move |transfer_id| {
            tracing::info!("Resume clicked for transfer: {}", transfer_id,);
            let mut transfers = local_transfers.lock().unwrap();
            if let Some(transfer) = transfers.iter_mut().find(|t| transfer_id == t.id) {
                transfer.status = TransferStatus::Resuming;

                // A paused sender task may still be unwinding and will read the
                // pause flag when it closes its connection. Give the resumed
                // task a fresh flag/token instead of resetting the old ones, so
                // the outgoing pause is still reported as ConnectionLoss rather
                // than Cancelled.
                let is_paused = Arc::new(AtomicBool::new(false));
                let cancel_token = CancellationToken::new();
                transfer.is_paused = is_paused.clone();
                transfer.cancel_token = cancel_token.clone();

                let target_addr = transfer.peer_addr;
                let paths = transfer.original_paths.clone();
                let sender_info = SenderInfo::from(&*config.lock().unwrap());

                let _ = event_resume_clone.send(GuiEvent::TransferResuming {
                    transfer_id: transfer_id.to_string(),
                });

                send_file_background(
                    event_resume_clone.clone(),
                    target_addr,
                    sender_info,
                    paths,
                    Some(Uuid::parse_str(&transfer_id).expect("Must be a valid UUID")),
                    Some((is_paused, cancel_token)),
                );
            }
        }
    });

    // Open Transfer Folder
    main_window.global::<Logic>().on_open_transfer_folder({
        let main_window_weak = main_window.as_weak();
        move |transfer_id| {
            let local_dir = {
                let completed = local_completed_transfers.lock().unwrap();
                completed
                    .iter()
                    .find(|x| transfer_id == x.id)
                    .map(|t| t.local_dir.clone())
            };
            let Some(local_dir) = local_dir else {
                return;
            };
            tracing::info!(
                "Opening folder for completed transfer: {}",
                local_dir.display()
            );
            let main_window_weak = main_window_weak.clone();
            tokio::task::spawn_blocking(move || {
                if let Err(e) = open::that(&local_dir) {
                    tracing::error!("Failed to open folder {}: {e}", local_dir.display());
                    show_toast(
                        main_window_weak,
                        format!("Could not open folder: {e}"),
                        ToastType::Error,
                    );
                }
            });
        }
    });

    /*
    // Device Send Dropped File
    main_window.global::<Logic>().on_device_send_dropped_file({
        let event_tx = event_tx.clone();
        move |dev, data_transfer| {
            if let Ok(text) = data_transfer.plain_text() {
                let mut paths = Vec::new();
                for line in text.lines() {
                    let line = line.trim();
                    if let Some(path_str) = line.strip_prefix("file://") {
                        if let Ok(decoded) = urlencoding::decode(path_str) {
                            paths.push(PathBuf::from(decoded.into_owned()));
                        }
                    } else if !line.is_empty() {
                        paths.push(PathBuf::from(line));
                    }
                }
                if !paths.is_empty() {
                    let target_addr = SocketAddr::new(dev.ip.parse().unwrap(), dev.port as u16);
                    send_file_background(event_tx.clone(), target_addr, paths);
                }
            }
        }
    });

    // Direct Send Dropped File
    main_window.global::<Logic>().on_direct_send_dropped_file({
        let event_tx = event_tx.clone();
        move |ip_str, data_transfer| {
            if let Ok(text) = data_transfer.plain_text() {
                let mut paths = Vec::new();
                for line in text.lines() {
                    let line = line.trim();
                    if let Some(path_str) = line.strip_prefix("file://") {
                        if let Ok(decoded) = urlencoding::decode(path_str) {
                            paths.push(PathBuf::from(decoded.into_owned()));
                        }
                    } else if !line.is_empty() {
                        paths.push(PathBuf::from(line));
                    }
                }
                if !paths.is_empty() {
                    let ip_str = ip_str.to_string();
                    let target_addr: Result<SocketAddr, _> = if ip_str.contains(':') {
                        ip_str.parse()
                    } else {
                        format!("{}:{}", ip_str, SERVER_PORT).parse()
                    };

                    if let Ok(target_addr) = target_addr {
                        send_file_background(event_tx.clone(), target_addr, paths);
                    }
                }
            }
        }
    });
    */

    // Send Text to Device
    main_window.global::<Logic>().on_send_text_to_device({
        let config = config.clone();
        let event_tx = event_tx.clone();
        move |dev, text| {
            let Some(target_addr) = parse_device_addr(&dev.ip, dev.port) else {
                let _ = event_tx.send(GuiEvent::OperationError(
                    "This device has an invalid address. Wait for it to be rediscovered."
                        .to_string(),
                ));
                return;
            };
            let text_content = text.to_string();
            let sender_info = SenderInfo::from(&*config.lock().unwrap());
            let event_tx = event_tx.clone();

            tokio::spawn(async move {
                let send_type = net::SendType::Text(text_content);
                if let Err(e) = net::Sender::connect(
                    target_addr,
                    send_type,
                    sender_info,
                    CancellationToken::new(),
                    Uuid::new_v4(),
                )
                .await
                {
                    let error = net::classify_transfer_error(&e);
                    let detail = crate::state::transfer_error_detail(&error);
                    tracing::error!("Failed to send text to device: {e}");
                    let _ = event_tx.send(GuiEvent::OperationError(format!(
                        "Failed to send text: {detail}"
                    )));
                }
            });
        }
    });

    // Send Text Direct
    main_window.global::<Logic>().on_send_text_direct({
        let config = config.clone();
        let event_tx = event_tx.clone();
        move |ip_str, text| {
            let Some(target_addr) = parse_target_addr(&ip_str) else {
                let _ = event_tx.send(GuiEvent::OperationError(
                    "Invalid target IP address. Use an IP like 192.168.1.100 or 192.168.1.100:6967."
                        .to_string(),
                ));
                return;
            };
            let text_content = text.to_string();
            let sender_info = SenderInfo::from(&*config.lock().unwrap());
            let event_tx = event_tx.clone();
            tokio::spawn(async move {
                let send_type = net::SendType::Text(text_content);
                if let Err(e) = net::Sender::connect(
                    target_addr,
                    send_type,
                    sender_info,
                    CancellationToken::new(),
                    Uuid::new_v4(),
                )
                .await
                {
                    let error = net::classify_transfer_error(&e);
                    let detail = crate::state::transfer_error_detail(&error);
                    tracing::error!("Failed to send text direct: {e}");
                    let _ = event_tx.send(GuiEvent::OperationError(format!(
                        "Failed to send text: {detail}"
                    )));
                }
            });
        }
    });

    // Copy to Clipboard
    main_window
        .global::<Logic>()
        .on_copy_to_clipboard(move |text| {
            if let Ok(mut ctx) = arboard::Clipboard::new() {
                let _ = ctx.set_text(text.to_string());
            }
        });

    // Paste from Clipboard
    main_window
        .global::<Logic>()
        .on_paste_from_clipboard(move || {
            if let Ok(mut ctx) = arboard::Clipboard::new() {
                ctx.get_text().unwrap_or_default().into()
            } else {
                "".into()
            }
        });

    // Clear Clipboard History
    main_window.global::<Logic>().on_clear_clipboard_history({
        let main_window_weak = main_window.as_weak();
        move || {
            if let Some(ui) = main_window_weak.upgrade() {
                let empty_model = std::rc::Rc::new(slint::VecModel::default());
                ui.global::<AppData>()
                    .set_clipboard_history(empty_model.into());
            }
        }
    });
}

fn send_file_background(
    event_tx: mpsc::UnboundedSender<GuiEvent>,
    target_addr: SocketAddr,
    sender_info: SenderInfo,
    paths: Vec<PathBuf>,
    preset_id: Option<Uuid>,
    control: Option<(Arc<AtomicBool>, CancellationToken)>,
) {
    if paths.is_empty() {
        return;
    }

    let transfer_id = preset_id.unwrap_or_else(Uuid::new_v4);
    let tx_clone = event_tx.clone();
    let (is_paused, cancel_token) =
        control.unwrap_or_else(|| (Arc::new(AtomicBool::new(false)), CancellationToken::new()));

    tokio::spawn(async move {
        let job_name = generate_job_name(&paths);

        match net::Sender::connect(
            target_addr,
            net::SendType::Files(&paths),
            sender_info,
            cancel_token,
            transfer_id,
        )
        .await
        {
            Ok(Some(mut client)) => {
                // Determine a safe base parent directory to store completed reference
                let local_dir = paths[0]
                    .parent()
                    .map(|p| p.to_path_buf())
                    .unwrap_or_else(|| paths[0].clone());
                let total_bytes = client.get_total_bytes();
                let bytes_done = client.get_bytes_done();
                let files_done = client.get_files_done();
                let files_total = client.get_file_count();

                let _ = tx_clone.send(GuiEvent::TransferStarted {
                    transfer_id: transfer_id.to_string(),
                    is_sender: true,
                    is_paused: is_paused.clone(),
                    job_name: job_name.clone(),
                    total_bytes,
                    bytes_done,
                    files_done,
                    files_total,
                    cancel_token: client.cancel_token.clone(),
                    local_dir: local_dir.clone(),
                    peer_ip: target_addr.ip().to_string(),
                    original_paths: paths.clone(),
                    peer_addr: target_addr,
                });

                let observer = std::sync::Arc::new(crate::state::GuiTransferObserver {
                    tx: tx_clone.clone(),
                    is_sender: true,
                    target_dir: local_dir,
                });

                let pause_flag = is_paused.clone();
                match client.process_chunks(observer, is_paused).await {
                    Ok(()) => {
                        let _ = tx_clone.send(GuiEvent::TransferFinished {
                            transfer_id: transfer_id.to_string(),
                        });
                    }
                    Err(_) if client.cancel_token.is_cancelled() => {
                        // Intentional pause or cancel — send.rs already closed
                        // the connection with the appropriate reason ("Paused" or
                        // "Cancelled"). Report the pause only after all in-flight
                        // chunks have finished sending.
                        if pause_flag.load(std::sync::atomic::Ordering::Relaxed) {
                            let _ = tx_clone.send(GuiEvent::TransferPaused {
                                transfer_id: transfer_id.to_string(),
                            });
                        }
                    }
                    Err(e) => {
                        let error = net::classify_transfer_error(&e);
                        let _ = tx_clone.send(GuiEvent::TransferFailed {
                            transfer_id: transfer_id.to_string(),
                            error,
                        });
                    }
                }
            }
            Ok(None) => {
                let _ = tx_clone.send(GuiEvent::OperationError(format!(
                    "The receiver did not accept the transfer: {job_name}"
                )));
            }
            Err(e) => {
                let error = net::classify_transfer_error(&e);
                if error == TransferError::Cancelled {
                    let _ = tx_clone.send(GuiEvent::OperationError(format!(
                        "Transfer cancelled: {job_name}"
                    )));
                } else {
                    let detail = crate::state::transfer_error_detail(&error);
                    let _ = tx_clone.send(GuiEvent::OperationError(format!(
                        "Could not send {job_name}: {detail}"
                    )));
                }
            }
        }
    });
}
