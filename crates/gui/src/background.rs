use crate::GuiDevice;
use crate::GuiTransfer;
use crate::state::GuiEvent;
use crate::state::TransferStatus;
use crate::views::ToastType;
use crate::views::{
    AppData, ClipboardMessage, ConsentRequest, Device, MainWindow, ToastData, Transfer,
};
use slint::{ComponentHandle, Model, Weak};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tensou_core::discovery::DiscoveryEvent;
use tensou_core::protocol::TransferError;
use tokio::sync::mpsc;

/// Background task to process mDNS discovery
pub fn spawn_discovery(
    main_window_weak: &Weak<MainWindow>,
    mut devices_rx: mpsc::Receiver<DiscoveryEvent>,
    local_devices: Arc<Mutex<Vec<GuiDevice>>>,
) {
    let main_window_weak_devices = main_window_weak.clone();
    tokio::spawn(async move {
        while let Some(event) = devices_rx.recv().await {
            let mut devices = local_devices.lock().unwrap();
            match event {
                DiscoveryEvent::DeviceFound(discovered_device) => {
                    tracing::info!(
                        "Discovered device: name={}, uuid={}, os={}",
                        discovered_device.display_name,
                        discovered_device.device_uuid,
                        discovered_device.os_type
                    );
                    show_toast(
                        main_window_weak_devices.clone(),
                        format!("Device online: {}", discovered_device.display_name),
                        ToastType::Info,
                    );
                    // Check if we already have this device to prevent duplicate entries
                    devices.retain(|v| v.device_uuid != discovered_device.device_uuid);
                    devices.push(discovered_device.into());
                }
                DiscoveryEvent::DeviceLost {
                    fullname,
                    device_uuid,
                } => {
                    if device_uuid.is_empty() {
                        // Older/broken advertisements may lack a UUID.
                        let display_name = fullname.split("._").next().unwrap_or(&fullname);
                        devices.retain(|v| v.display_name != display_name);
                    } else {
                        devices.retain(|v| v.device_uuid != device_uuid);
                    }
                }
            }

            let slint_devices: Vec<Device> = devices
                .iter()
                .map(|d| {
                    let mut hash: u32 = 0;
                    for b in d.device_uuid.bytes() {
                        hash = hash.wrapping_add(b as u32).wrapping_mul(31);
                    }
                    let r = 120 + ((hash & 0xFF) % 100) as u8;
                    let g = 120 + (((hash >> 8) & 0xFF) % 100) as u8;
                    let b = 120 + (((hash >> 16) & 0xFF) % 100) as u8;
                    let color = slint::Color::from_rgb_u8(r, g, b);

                    Device {
                        display_name: d.display_name.clone().into(),
                        device_uuid: d.device_uuid.clone().into(),
                        os_type: d.os_type.clone().into(),
                        ip: d.ip.clone().into(),
                        port: d.port as i32,
                        initials: d.initials.clone().into(),
                        avatar_color: color,
                    }
                })
                .collect();

            let _ = main_window_weak_devices.upgrade_in_event_loop(move |ui| {
                let model = rc_model_from_vec(slint_devices);
                ui.global::<AppData>().set_devices(model);
            });
        }
    });
}

pub fn spawn_transfers(
    main_window_weak: &Weak<MainWindow>,
    local_transfers: Arc<Mutex<Vec<GuiTransfer>>>,
    local_completed_transfers: Arc<Mutex<Vec<GuiTransfer>>>,
    mut event_rx: mpsc::UnboundedReceiver<GuiEvent>,
    local_devices: Arc<Mutex<Vec<GuiDevice>>>,
) {
    let local_transfers_clone = local_transfers.clone();
    let local_completed_transfers_clone = local_completed_transfers.clone();
    let main_window_weak_transfers = main_window_weak.clone();
    tokio::spawn(async move {
        let mut clipboard_ctx = arboard::Clipboard::new().ok();
        let mut interval = tokio::time::interval(std::time::Duration::from_millis(33)); // ~30 FPS
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut active_dirty = false;
        let mut completed_dirty = false;
        let mut consent_to_set = None; // (has_consent, transfer_id, peer_ip, sender_info, job_name)

        loop {
            tokio::select! {
                maybe_event = event_rx.recv() => {
                    let event = match maybe_event {
                        Some(e) => e,
                        None => break, // Channel closed, exit task
                    };

                    let mut transfers = local_transfers_clone.lock().unwrap();
                    let mut completed_transfers = local_completed_transfers_clone.lock().unwrap();

                    match event {
                        GuiEvent::TransferStarted {
                            transfer_id,
                            is_sender,
                            is_paused,
                            job_name,
                            total_bytes,
                            bytes_done,
                            files_done,
                            files_total,
                            cancel_token,
                            local_dir,
                            peer_ip,
                            original_paths,
                            peer_addr,
                        } => {
                            let peer_name = {
                                let devices = local_devices.lock().unwrap();
                                let clean_peer_ip = peer_ip.split(':').next().unwrap_or(&peer_ip);
                                devices
                                    .iter()
                                    .find(|d| {
                                        let clean_dev_ip = d.ip.split(':').next().unwrap_or(&d.ip);
                                        clean_dev_ip == clean_peer_ip
                                    })
                                    .map(|d| d.display_name.clone())
                                    .unwrap_or_else(|| peer_ip.clone())
                            };

                             if let Some(t) = transfers.iter_mut().find(|x| x.id == transfer_id) {
                                t.cancel_token = cancel_token;
                                t.is_paused = is_paused;
                                t.bytes_done_at_start = bytes_done;
                                t.bytes_transferred = bytes_done;
                                t.files_done = files_done;
                                t.files_total = files_total;
                                t.status_detail.clear();
                                t.start_time = std::time::Instant::now();
                                t.status = TransferStatus::Active;
                            } else {
                                transfers.push(GuiTransfer {
                                    id: transfer_id,
                                    is_sender,
                                    is_paused,
                                    job_name: job_name.clone(),
                                    total_bytes,
                                    bytes_transferred: bytes_done,
                                    bytes_done_at_start: bytes_done,
                                    files_done,
                                    files_total,
                                    status_detail: String::new(),
                                    start_time: std::time::Instant::now(),
                                    cancel_token,
                                    local_dir,
                                    status: TransferStatus::Active,
                                    timestamp: chrono::Local::now().format("%Y-%m-%d %H:%M:%S").to_string(),
                                    peer_name,
                                    original_paths,
                                    peer_addr,
                                });

                                show_toast(
                                    main_window_weak_transfers.clone(),
                                    format!("Started: {}", job_name),
                                    ToastType::Info,
                                );
                            }
                            active_dirty = true;
                            completed_dirty = true;
                        }
                        GuiEvent::ChunkTransferred { transfer_id, bytes } => {
                            if let Some(t) = transfers.iter_mut().find(|x| x.id == transfer_id) {
                                t.bytes_transferred = (t.bytes_transferred + bytes).min(t.total_bytes);
                            }
                            active_dirty = true;
                        }
                        GuiEvent::FileCompleted { transfer_id } => {
                            if let Some(t) = transfers.iter_mut().find(|x| x.id == transfer_id) {
                                t.files_done += 1;
                                if t.files_total > 0 {
                                    t.files_done = t.files_done.min(t.files_total);
                                }
                            }
                            active_dirty = true;
                        }
                        GuiEvent::TransferFinished { transfer_id, } => {
                            if let Some(pos) = transfers.iter().position(|x| x.id == transfer_id) {
                                let mut completed_t = transfers.remove(pos);
                                completed_t.bytes_transferred = completed_t.total_bytes;
                                if completed_t.files_total > 0 {
                                    completed_t.files_done = completed_t.files_total;
                                }
                                completed_t.status_detail.clear();
                                completed_t.status = TransferStatus::Completed;
                                show_toast(
                                    main_window_weak_transfers.clone(),
                                    format!("Completed: {}", completed_t.job_name),
                                    ToastType::Success,
                                );
                                completed_transfers.push(completed_t);
                            }
                            active_dirty = true;
                            completed_dirty = true;
                        }
                        GuiEvent::TransferFailed {
                            transfer_id,
                            error,
                        } => {
                            let detail = crate::state::transfer_error_detail(&error);
                            if let Some(pos) = transfers.iter().position(|x| x.id == transfer_id) {
                                if error == TransferError::Cancelled {
                                    let mut failed_t = transfers.remove(pos);
                                    failed_t.status = TransferStatus::Cancelled;
                                    failed_t.status_detail.clear();
                                    show_toast(
                                        main_window_weak_transfers.clone(),
                                        format!("Cancelled: {}", failed_t.job_name),
                                        ToastType::Info,
                                    );
                                    completed_transfers.push(failed_t);
                                } else if matches!(
                                    transfers[pos].status,
                                    TransferStatus::Pausing | TransferStatus::Paused
                                ) {
                                    transfers[pos].status = TransferStatus::Paused;
                                    show_toast(
                                        main_window_weak_transfers.clone(),
                                        format!("Paused: {}", transfers[pos].job_name),
                                        ToastType::Info,
                                    );
                                } else if !transfers[pos].is_sender && error == TransferError::ConnectionLoss {
                                    transfers[pos].status = TransferStatus::Paused;
                                    show_toast(
                                        main_window_weak_transfers.clone(),
                                        format!("Connection suspended. Waiting for sender: {}", transfers[pos].job_name),
                                        ToastType::Info,
                                    );
                                } else {
                                    let mut failed_t = transfers.remove(pos);
                                    failed_t.status = TransferStatus::Failed;
                                    failed_t.status_detail = detail.clone();
                                    show_toast(
                                        main_window_weak_transfers.clone(),
                                        format!("Failed: {} ({detail})", failed_t.job_name),
                                        ToastType::Error,
                                    );
                                    completed_transfers.push(failed_t);
                                }
                            }
                            active_dirty = true;
                            completed_dirty = true;
                        }
                        GuiEvent::TextReceived {
                            job_name,
                            content,
                            peer_ip,
                        } => {
                            show_toast(
                                main_window_weak_transfers.clone(),
                                format!("Received text from {}", job_name),
                                ToastType::Success,
                            );

                            if let Some(ref mut ctx) = clipboard_ctx {
                                let _ = ctx.set_text(content.clone());
                            }

                            let _ = main_window_weak_transfers.upgrade_in_event_loop(move |ui| {
                                let app_data = ui.global::<AppData>();
                                let current_history = app_data.get_clipboard_history();
                                let vec_model = slint::VecModel::default();

                                let new_msg = ClipboardMessage {
                                    id: rand::random::<i32>(),
                                    sender_name: job_name.into(),
                                    sender_ip: peer_ip.into(),
                                    content: content.into(),
                                };

                                vec_model.push(new_msg);
                                for old_msg in current_history.iter() {
                                    vec_model.push(old_msg.clone());
                                }
                                app_data.set_clipboard_history(slint::ModelRc::new(vec_model));
                            });
                        }
                        GuiEvent::IncomingConsentRequest {
                            transfer_id,
                            peer,
                            sender,
                            job_name,
                        } => {
                            consent_to_set = Some((true, transfer_id, peer.ip().to_string(), sender, job_name));
                            active_dirty = true; // Refresh to show consent modal
                        }
                        GuiEvent::TransferReconnecting { transfer_id, attempt } => {
                            if let Some(t) = transfers.iter_mut().find(|x| x.id == transfer_id) {
                                t.status = TransferStatus::Reconnecting { attempt };
                            }
                            active_dirty = true;
                        }
                        GuiEvent::TransferReconnected { transfer_id, } => {
                            if let Some(t) = transfers.iter_mut().find(|x| x.id == transfer_id) {
                                t.status = TransferStatus::Active;
                                t.start_time = std::time::Instant::now();
                                t.bytes_done_at_start = t.bytes_transferred;
                            }
                            active_dirty = true;
                        }
                        GuiEvent::TransferPausing { transfer_id } => {
                            if let Some(t) = transfers.iter_mut().find(|x| x.id == transfer_id) {
                                if t.status == TransferStatus::Active {
                                    t.status = TransferStatus::Pausing;
                                }
                            }
                            active_dirty = true;
                        }
                        GuiEvent::TransferPaused { transfer_id } => {
                            if let Some(t) = transfers.iter_mut().find(|x| x.id == transfer_id) {
                                t.status = TransferStatus::Paused;
                            }
                            active_dirty = true;
                        }
                        GuiEvent::TransferResuming { transfer_id, } => {
                            if let Some(t) = transfers.iter_mut().find(|x| x.id == transfer_id) {
                                t.status = TransferStatus::Resuming;
                            }
                            active_dirty = true;
                        }
                        GuiEvent::ReceiverError(message) => {
                            let ui_message = message.clone();
                            let _ = main_window_weak_transfers.upgrade_in_event_loop(move |ui| {
                                let app_data = ui.global::<AppData>();
                                app_data.set_receiver_status_error(true);
                                app_data.set_receiver_status(ui_message.into());
                            });
                            show_toast(
                                main_window_weak_transfers.clone(),
                                message,
                                ToastType::Error,
                            );
                        }
                        GuiEvent::ReceiverStatus { message, is_error } => {
                            let _ = main_window_weak_transfers.upgrade_in_event_loop(move |ui| {
                                let app_data = ui.global::<AppData>();
                                app_data.set_receiver_status_error(is_error);
                                app_data.set_receiver_status(message.into());
                            });
                        }
                        GuiEvent::OperationError(message) => {
                            show_toast(
                                main_window_weak_transfers.clone(),
                                message,
                                ToastType::Error,
                            );
                        }
                    }
                }
                _ = interval.tick() => {
                    if active_dirty || completed_dirty {
                        let update_active = active_dirty;
                        let update_completed = completed_dirty;
                        active_dirty = false;
                        completed_dirty = false;

                        let slint_transfers = if update_active {
                            let transfers = local_transfers_clone.lock().unwrap();
                            Some(transfers
                                .iter()
                                .map(|t| {
                                    let display_bytes = t.bytes_transferred.min(t.total_bytes);
                                    let trans_mb = display_bytes as f64 / 1_048_576.0;
                                    let total_mb = t.total_bytes as f64 / 1_048_576.0;
                                    let remaining = t.total_bytes.saturating_sub(display_bytes);

                                    let raw_progress = if t.total_bytes > 0 {
                                        (display_bytes as f32 / t.total_bytes as f32).min(1.0)
                                    } else {
                                        0.0
                                    };
                                    // Hold at 99% until every file is finished so the bar
                                    // does not sit at 100% while the tiny-file tail drains.
                                    let progress = if t.files_total > 0 && t.files_done < t.files_total {
                                        raw_progress.min(0.99)
                                    } else {
                                        raw_progress
                                    };

                                    let elapsed = t.start_time.elapsed().as_secs_f64();
                                    let new_bytes = t.bytes_transferred.saturating_sub(t.bytes_done_at_start);
                                    let speed_eta = match &t.status {
                                        TransferStatus::Reconnecting { attempt } => {
                                            format!("Reconnecting ({})", attempt)
                                        }
                                        TransferStatus::Pausing => "Pausing...".to_string(),
                                        TransferStatus::Paused => "Paused".to_string(),
                                        TransferStatus::Resuming => "Resuming...".to_string(),
                                        _ => {
                                            if elapsed > 0.0 && new_bytes > 0 {
                                                let speed = new_bytes as f64 / elapsed;
                                                let speed_mb = speed / 1_048_576.0;
                                                let eta = remaining as f64 / speed;
                                                format!(
                                                    "{:.1} MB/s | ETA: {}",
                                                    speed_mb,
                                                    format_duration(eta)
                                                )
                                            } else {
                                                "Waiting...".to_string()
                                            }
                                        }
                                    };

                                    let (pause_button_text, pause_button_enabled, is_paused) =
                                        match &t.status {
                                            TransferStatus::Pausing => {
                                                ("Pausing...", false, false)
                                            }
                                            TransferStatus::Paused => ("Resume", true, true),
                                            TransferStatus::Resuming => {
                                                ("Resuming...", false, false)
                                            }
                                            _ => ("Pause", true, false),
                                        };

                                    let bytes_label = if t.bytes_done_at_start > 0 {
                                        format!("{:.1} / {:.1} MB (+{:.1} MB resumed)",
                                            trans_mb, total_mb,
                                            t.bytes_done_at_start as f64 / 1_048_576.0)
                                    } else {
                                        format!("{:.1} / {:.1} MB", trans_mb, total_mb)
                                    };
                                    let files_label = if t.files_total > 0 {
                                        format!(
                                            "{} / {} files",
                                            t.files_done.min(t.files_total),
                                            t.files_total
                                        )
                                    } else {
                                        String::new()
                                    };

                                    Transfer {
                                        id: t.id.clone().into(),
                                        is_sender: t.is_sender,
                                        job_name: t.job_name.clone().into(),
                                        total_bytes: format!("{:.1} MB", total_mb).into(),
                                        bytes_transferred: bytes_label.into(),
                                        files_progress: files_label.into(),
                                        progress,
                                        speed_eta: speed_eta.into(),
                                        status_detail: "".into(),
                                        pause_button_text: pause_button_text.into(),
                                        pause_button_enabled,
                                        is_paused,
                                        timestamp: t.timestamp.clone().into(),
                                        peer_name: t.peer_name.clone().into(),
                                    }
                                })
                                .collect::<Vec<Transfer>>())
                        } else {
                            None
                        };

                        let slint_completed = if update_completed {
                            let completed_transfers = local_completed_transfers_clone.lock().unwrap();
                            Some(completed_transfers
                                .iter()
                                .map(|t| {
                                    let total_mb = t.total_bytes as f64 / 1_048_576.0;
                                    Transfer {
                                        id: t.id.clone().into(),
                                        is_sender: t.is_sender,
                                        job_name: t.job_name.clone().into(),
                                        total_bytes: format!("{:.1} MB", total_mb).into(),
                                        bytes_transferred: format!("{:.1} MB", total_mb).into(),
                                        files_progress: "".into(),
                                        progress: 1.0,
                                        speed_eta: t.status.to_string().into(),
                                        status_detail: t.status_detail.clone().into(),
                                        pause_button_text: "Pause".into(),
                                        pause_button_enabled: false,
                                        is_paused: false,
                                        timestamp: t.timestamp.clone().into(),
                                        peer_name: t.peer_name.clone().into(),
                                    }
                                })
                                .collect::<Vec<Transfer>>())
                        } else {
                            None
                        };

                        let consent_data = consent_to_set.take();

                        let _ = main_window_weak_transfers.upgrade_in_event_loop(move |ui| {
                            if let Some(active) = slint_transfers {
                                let current_model = ui.global::<AppData>().get_active_transfers();

                                if let Some(vec_model) = current_model
                                    .as_any()
                                    .downcast_ref::<slint::VecModel<Transfer>>()
                                {
                                    if vec_model.row_count() == active.len() {
                                        for (i, transfer) in active.into_iter().enumerate() {
                                            vec_model.set_row_data(i, transfer);
                                        }
                                    } else {
                                        vec_model.set_vec(active);
                                    }
                                }
                            }

                            if let Some(completed) = slint_completed {
                                let current_completed = ui.global::<AppData>().get_completed_transfers();
                                if let Some(vec_model) = current_completed
                                    .as_any()
                                    .downcast_ref::<slint::VecModel<Transfer>>()
                                {
                                    vec_model.set_vec(completed);
                                }
                            }

                            if let Some((has_req, id, ip, sender, name)) = consent_data {
                                ui.global::<AppData>().set_has_consent_request(has_req);

                                let consent_req = ConsentRequest {
                                    transfer_id: id.into(),
                                    peer_ip: ip.clone().into(),
                                    device_name: sender.display_name.into(),
                                    device_os: crate::state::normalize_os_type(&sender.os_type).into(),
                                    job_name: name.into(),
                                };
                                ui.global::<AppData>().set_consent_request(consent_req);
                            }
                        });
                    }
                }
            }
        }
    });
}

pub fn rc_model_from_vec<T: Clone + 'static>(v: Vec<T>) -> slint::ModelRc<T> {
    let vec_model = slint::VecModel::from(v);
    slint::ModelRc::new(vec_model)
}

fn format_duration(seconds: f64) -> String {
    let secs = seconds.max(0.0).round() as u64;
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m {:02}s", secs / 60, secs % 60)
    } else {
        format!("{}h {:02}m", secs / 3600, (secs % 3600) / 60)
    }
}

static TOAST_GENERATION: AtomicU64 = AtomicU64::new(0);

pub(crate) fn show_toast(ui_weak: Weak<MainWindow>, message: String, toast_type: ToastType) {
    let generation = TOAST_GENERATION.fetch_add(1, Ordering::Relaxed) as i32;
    let _ = ui_weak.upgrade_in_event_loop(move |ui| {
        let toast = ui.global::<ToastData>();
        toast.set_message(message.into());
        toast.set_toast_type(toast_type);
        toast.set_generation(generation);
        toast.set_show(true);
    });

    let ui_weak_clone = ui_weak.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        let _ = ui_weak_clone.upgrade_in_event_loop(move |ui| {
            let toast = ui.global::<ToastData>();
            if toast.get_generation() == generation {
                toast.set_show(false);
            }
        });
    });
}
