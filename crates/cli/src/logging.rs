use std::path::{Path, PathBuf};

use anyhow::Context;
use tracing_subscriber::{
    filter::{EnvFilter, LevelFilter},
    fmt,
    prelude::*,
};

/// Keeps the non-blocking file appender worker alive for the lifetime of the process.
#[must_use]
pub struct LoggingGuard {
    _file_worker: tracing_appender::non_blocking::WorkerGuard,
}

/// Dependencies that are known to be noisy on stderr / not useful to end users.
const NOISY_STDERR_TARGETS: &[&str] = &["winit", "quinn", "mdns_sd", "tracing::span"];

pub fn init(verbose: u8, log_file: Option<&Path>) -> anyhow::Result<LoggingGuard> {
    let stderr_level = match verbose {
        0 => LevelFilter::WARN,
        1 => LevelFilter::INFO,
        2 => LevelFilter::DEBUG,
        _ => LevelFilter::TRACE,
    };

    let file_path = log_file.map(Path::to_path_buf).unwrap_or_else(|| {
        dirs::data_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join("tensou")
            .join("tensou.log")
    });

    let file_name = file_path
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("Invalid log file path: {}", file_path.display()))?;
    let parent = file_path
        .parent()
        .filter(|path| !path.as_os_str().is_empty());
    if let Some(parent) = parent {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("Failed to create log directory {}", parent.display()))?;
    }

    let file_appender =
        tracing_appender::rolling::never(parent.unwrap_or_else(|| Path::new(".")), file_name);
    let (non_blocking, file_worker) = tracing_appender::non_blocking(file_appender);

    let stderr_filter = {
        let mut filter = EnvFilter::builder()
            .with_default_directive(stderr_level.into())
            .parse_lossy("");
        for target in NOISY_STDERR_TARGETS {
            let directive = format!("{target}=off")
                .parse()
                .expect("static filter directive should be valid");
            filter = filter.add_directive(directive);
        }
        filter
    };

    // File logs are always useful for diagnostics even when stderr is quiet.
    // `RUST_LOG` can override the defaults for both our crates and dependencies.
    let file_filter = {
        let builder = EnvFilter::builder().with_default_directive(LevelFilter::WARN.into());
        match std::env::var("RUST_LOG") {
            Ok(directives) if !directives.trim().is_empty() => builder.parse_lossy(directives),
            _ => builder.parse_lossy("tensou_core=debug,tensou_cli=debug,tensou_gui=debug"),
        }
    };

    let stderr_layer = fmt::layer()
        .with_writer(anstream::stderr)
        .with_ansi(true)
        .with_level(true)
        .with_target(false)
        .with_filter(stderr_filter);

    let file_layer = fmt::layer()
        .with_writer(non_blocking)
        .with_ansi(false)
        .with_level(true)
        .with_target(true)
        .with_file(true)
        .with_line_number(true)
        .with_filter(file_filter);

    tracing_subscriber::registry()
        .with(stderr_layer)
        .with(file_layer)
        .init();

    Ok(LoggingGuard {
        _file_worker: file_worker,
    })
}
