use tempfile::tempdir;
use tensou_core::{config::Config, init_transport, transport};

#[test]
fn config_load_does_not_initialize_transport_before_overrides() {
    let dir = tempdir().unwrap();

    let expected_path = dir.path().join("config.toml");
    // SAFETY: This is the only test in this integration-test binary. No other
    // threads access the process environment while it is being mutated.
    unsafe {
        std::env::set_var("TENSOU_CONFIG_PATH", &expected_path);
    }

    let mut config = Config::load_or_create().expect("failed to load default config");
    let config_path = Config::config_path().expect("config path should resolve");
    assert_eq!(config_path, expected_path);
    assert!(
        config_path.exists(),
        "default config should have been saved"
    );

    config.transport_config.chunk_size = 123_456;
    init_transport(config.transport_config);

    assert_eq!(transport().chunk_size, 123_456);
}
