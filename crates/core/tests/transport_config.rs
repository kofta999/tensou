use tempfile::tempdir;
use tensou_core::{config::Config, init_transport, transport};

#[test]
fn config_load_does_not_initialize_transport_before_overrides() {
    let dir = tempdir().unwrap();

    // SAFETY: This is the only test in this integration-test binary. No other
    // threads access the process environment while it is being mutated.
    unsafe {
        #[cfg(target_os = "linux")]
        std::env::set_var("XDG_CONFIG_HOME", dir.path());
        #[cfg(target_os = "macos")]
        std::env::set_var("HOME", dir.path());
        #[cfg(target_os = "windows")]
        std::env::set_var("APPDATA", dir.path());
    }

    let mut config = Config::load_or_create().expect("failed to load default config");
    let config_path = Config::config_path().expect("config path should resolve");
    assert!(
        config_path.starts_with(dir.path()),
        "config path escaped temp dir: {}",
        config_path.display()
    );
    assert!(
        config_path.exists(),
        "default config should have been saved"
    );

    config.transport_config.chunk_size = 123_456;
    init_transport(config.transport_config);

    assert_eq!(transport().chunk_size, 123_456);
}
