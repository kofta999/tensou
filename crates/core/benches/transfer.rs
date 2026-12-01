use async_trait::async_trait;
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use tensou_core::config::Config;
use tensou_core::net::{ReceiverDaemon, SendType, Sender};
use tensou_core::protocol::{SenderInfo, TransferConsentHandler, TransferMode, TransferObserver};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

struct Fixture {
    name: &'static str,
    large_size: u64,
    large_count: u64,
    small_size: u64,
    small_count: u64,
}

impl Fixture {
    fn total_bytes(&self) -> u64 {
        self.large_size * self.large_count + self.small_size * self.small_count
    }
}

const FAST_FIXTURES: &[Fixture] = &[
    Fixture {
        name: "256MB_Single",
        large_size: 256 * 1024 * 1024,
        large_count: 1,
        small_size: 0,
        small_count: 0,
    },
    Fixture {
        name: "4KB_small_5K",
        large_size: 0,
        large_count: 0,
        small_size: 4 * 1024,
        small_count: 5_000,
    },
    Fixture {
        name: "1MB_medium_250",
        large_size: 1024 * 1024,
        large_count: 250,
        small_size: 0,
        small_count: 0,
    },
    Fixture {
        name: "mixed_realistic",
        large_size: 64 * 1024 * 1024,
        large_count: 4,
        small_size: 4 * 1024,
        small_count: 500,
    },
];

const FULL_FIXTURES: &[Fixture] = &[
    Fixture {
        name: "1GB_Single",
        large_size: 1024 * 1024 * 1024,
        large_count: 1,
        small_size: 0,
        small_count: 0,
    },
    Fixture {
        name: "4KB_small_10K",
        large_size: 0,
        large_count: 0,
        small_size: 4 * 1024,
        small_count: 10_000,
    },
    Fixture {
        name: "4KB_small_100K",
        large_size: 0,
        large_count: 0,
        small_size: 4 * 1024,
        small_count: 100_000,
    },
    Fixture {
        name: "1K_medium_1MB",
        large_size: 1024 * 1024,
        large_count: 1000,
        small_size: 0,
        small_count: 0,
    },
    Fixture {
        name: "mixed_realistic",
        large_size: 100 * 1024 * 1024,
        large_count: 10,
        small_size: 4 * 1024,
        small_count: 1_000,
    },
];

struct AutoAccept;

#[async_trait]
impl TransferConsentHandler for AutoAccept {
    async fn request_consent(
        &self,
        _peer: SocketAddr,
        _sender_info: &SenderInfo,
        _job_name: &str,
    ) -> bool {
        true
    }
}

struct TestObserver;
impl TransferObserver for TestObserver {}

fn make_sender_info() -> SenderInfo {
    SenderInfo {
        display_name: "BenchSender".to_string(),
        device_uuid: "bench-uuid-123".to_string(),
        os_type: "linux".to_string(),
    }
}

fn make_config(dest: &Path) -> Arc<Mutex<Config>> {
    Arc::new(Mutex::new(Config {
        target_dir: dest.to_path_buf(),
        transfer_mode: TransferMode::Overwrite,
        ..Default::default()
    }))
}

async fn spawn_daemon(
    config: Arc<Mutex<Config>>,
    consent: Arc<dyn TransferConsentHandler>,
    observer: Arc<dyn TransferObserver>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let daemon =
        ReceiverDaemon::new_without_discovery("127.0.0.1:0".parse().unwrap(), config).unwrap();
    let addr = daemon.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let (_tx, rx) = tokio::sync::mpsc::channel::<()>(1);
        daemon
            .run(consent, observer, CancellationToken::new(), rx)
            .await;
    });
    tokio::task::yield_now().await;
    (addr, handle)
}

fn create_test_file(path: &Path, size_bytes: u64) {
    let mut file = std::fs::File::create(path).unwrap();
    let chunk_size = 4 * 1024 * 1024;
    let chunk = vec![0xABu8; (size_bytes as usize).min(chunk_size)];
    let mut remaining = size_bytes;

    while remaining > 0 {
        let to_write = (remaining as usize).min(chunk.len());
        file.write_all(&chunk[..to_write]).unwrap();
        remaining -= to_write as u64;
    }
    file.flush().unwrap();
}

fn make_tempdir(base: Option<&PathBuf>) -> tempfile::TempDir {
    match base {
        Some(dir) => tempfile::tempdir_in(dir).unwrap(),
        None => tempfile::tempdir().unwrap(),
    }
}

fn benchmark_transfer(c: &mut Criterion) {
    let _ = rustls::crypto::ring::default_provider().install_default();

    let use_full = std::env::var("TENSOU_BENCH_FULL").is_ok_and(|v| v == "1");
    let bench_dir = std::env::var("TENSOU_BENCH_DIR").ok().map(PathBuf::from);
    let fixtures = if use_full {
        FULL_FIXTURES
    } else {
        FAST_FIXTURES
    };

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();

    let mut group = c.benchmark_group("transfer");
    group.sample_size(10);
    group.warm_up_time(std::time::Duration::from_secs(1));
    group.measurement_time(std::time::Duration::from_secs(if use_full {
        60
    } else {
        10
    }));

    for fixture in fixtures {
        let source_dir = make_tempdir(bench_dir.as_ref());

        for i in 0..fixture.large_count {
            let source_path = source_dir
                .path()
                .join(format!("large_{i}_{}.bin", fixture.name));
            create_test_file(&source_path, fixture.large_size);
        }
        for i in 0..fixture.small_count {
            let source_path = source_dir
                .path()
                .join(format!("small_{i}_{}.bin", fixture.name));
            create_test_file(&source_path, fixture.small_size);
        }

        group.throughput(Throughput::Bytes(fixture.total_bytes()));

        group.bench_function(fixture.name, |b| {
            b.iter_custom(|iters| {
                let mut total_duration = std::time::Duration::ZERO;

                for _ in 0..iters {
                    let dest_dir = make_tempdir(bench_dir.as_ref());
                    let (addr, server_handle) = rt.block_on(spawn_daemon(
                        make_config(dest_dir.path()),
                        Arc::new(AutoAccept),
                        Arc::new(TestObserver),
                    ));

                    let start = std::time::Instant::now();
                    rt.block_on(async {
                        let mut client = Sender::connect(
                            addr,
                            SendType::Files(&[source_dir.path().to_path_buf()]),
                            make_sender_info(),
                            CancellationToken::new(),
                            Uuid::new_v4(),
                        )
                        .await
                        .unwrap()
                        .unwrap();

                        client
                            .process_chunks(
                                Arc::new(TestObserver),
                                Arc::new(AtomicBool::new(false)),
                            )
                            .await
                            .unwrap();
                    });
                    total_duration += start.elapsed();

                    server_handle.abort();
                }

                total_duration
            });
        });
    }

    group.finish();
}

fn benchmark_disk_baseline(c: &mut Criterion) {
    let data = vec![0xABu8; 4096];
    let mut group = c.benchmark_group("disk_baseline");
    group.sample_size(10);
    group.warm_up_time(std::time::Duration::from_secs(1));
    group.measurement_time(std::time::Duration::from_secs(5));

    group.bench_function("5K_raw_creates_tmpfs", |b| {
        b.iter(|| {
            let dir = tempfile::tempdir().unwrap();
            for i in 0..5_000u64 {
                let path = dir.path().join(format!("file_{i}.bin"));
                std::fs::write(&path, &data).unwrap();
            }
        });
    });

    group.finish();
}

criterion_group!(benches, benchmark_transfer, benchmark_disk_baseline);
criterion_main!(benches);
