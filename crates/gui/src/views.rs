use crate::{
    background, callbacks,
    state::{ConfigChange, ConsentRegistry, GuiDevice, GuiEvent, GuiTransfer},
};
use std::sync::Arc;
use std::sync::Mutex;
use tensou_core::config::Config;
use tensou_core::discovery::DiscoveryEvent;
use tokio::sync::mpsc;

slint::include_modules!();

pub fn run_gui(
    devices_rx: mpsc::Receiver<DiscoveryEvent>,
    event_tx: mpsc::UnboundedSender<GuiEvent>,
    event_rx: mpsc::UnboundedReceiver<GuiEvent>,
    consent_registry: Arc<ConsentRegistry>,
    config: Arc<Mutex<Config>>,
    control_tx: mpsc::Sender<ConfigChange>,
) -> anyhow::Result<()> {
    // The software renderer has black-frame/rendering issues on Windows.
    // Use OpenGL (femtovg) there and keep the lightweight software renderer elsewhere.
    #[cfg(target_os = "windows")]
    let renderer = "femtovg";
    #[cfg(not(target_os = "windows"))]
    let renderer = "software";

    let selector = slint::BackendSelector::new()
        .backend_name("winit".into())
        .renderer_name(renderer.into());
    if let Err(err) = selector.select() {
        tracing::error!("Failed to select backend/renderer: {:?}", err);
    }

    let main_window = MainWindow::new()?;
    let main_window_weak = main_window.as_weak();

    {
        let cfg = config.lock().unwrap();
        let app_data = main_window.global::<AppData>();
        app_data.set_device_uuid(cfg.device_uuid.clone().into());
        app_data.set_display_name(cfg.display_name.clone().into());
        app_data.set_os_type(crate::state::normalize_os_type(&cfg.os_type).into());
        app_data.set_download_dir(cfg.target_dir.to_string_lossy().to_string().into());
        let mode_val = match cfg.transfer_mode {
            tensou_core::protocol::TransferMode::Unique => 0,
            tensou_core::protocol::TransferMode::Overwrite => 1,
            tensou_core::protocol::TransferMode::Sync => 2,
        };
        app_data.set_transfer_mode(mode_val);
        app_data.set_auto_accept(cfg.auto_accept);
        app_data.set_listen_port(cfg.listen_port.to_string().into());
    }

    let local_transfers = Arc::new(std::sync::Mutex::new(Vec::<GuiTransfer>::new()));
    let local_completed_transfers = Arc::new(std::sync::Mutex::new(Vec::<GuiTransfer>::new()));

    // Create a mutable model and attach it to the UI immediately
    let initial_transfers_model = std::rc::Rc::new(slint::VecModel::<Transfer>::default());
    main_window
        .global::<AppData>()
        .set_active_transfers(initial_transfers_model.clone().into());

    let initial_completed_model = std::rc::Rc::new(slint::VecModel::<Transfer>::default());
    main_window
        .global::<AppData>()
        .set_completed_transfers(initial_completed_model.clone().into());

    callbacks::setup(
        &main_window,
        event_tx,
        consent_registry,
        config,
        local_transfers.clone(),
        local_completed_transfers.clone(),
        control_tx,
    );

    let local_devices = Arc::new(std::sync::Mutex::new(Vec::<GuiDevice>::new()));

    background::spawn_discovery(&main_window_weak, devices_rx, local_devices.clone());
    background::spawn_transfers(
        &main_window_weak,
        local_transfers,
        local_completed_transfers,
        event_rx,
        local_devices,
    );

    main_window.run()?;
    Ok(())
}
