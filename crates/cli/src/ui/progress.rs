use indicatif::{ProgressBar, ProgressStyle};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use crate::ui::style::{CYAN, GREEN, style_text};

pub fn create_transfer_pb(total_bytes: u64) -> ProgressBar {
    let pb = ProgressBar::new(total_bytes);

    let style = ProgressStyle::default_bar()
        .template(
            "{spinner:.green} {msg:.bold} [{bar:40.cyan/blue}] {binary_bytes} / {binary_total_bytes} ({percent}%) {binary_bytes_per_sec} | {eta}"
        )
        .unwrap()
        .progress_chars("━╾─");

    pb.set_style(style);

    pb
}

pub fn display_sender_summary(files_total: u64, total_bytes: u64, start: Instant) {
    let elapsed = start.elapsed();
    let avg_speed = if elapsed.as_secs_f64() > 0.0 {
        total_bytes as f64 / elapsed.as_secs_f64()
    } else {
        0.0
    };
    anstream::println!(
        "\n{} {} files / {} in {:.1}s ({:.1} MiB/s)",
        style_text(GREEN, "✓ Transfer complete:"),
        style_text(CYAN, files_total.to_string().as_str()),
        style_text(CYAN, to_formatted_size(total_bytes).as_str()),
        elapsed.as_secs_f64(),
        avg_speed / 1024.0 / 1024.0
    );

    tracing::info!(
        target: "tensou::cli",
        files = files_total,
        bytes = total_bytes,
        duration_secs = elapsed.as_secs_f64(),
        avg_speed_mbps = avg_speed / 1024.0 / 1024.0,
        "Send session completed"
    );
}

fn to_formatted_size(bytes: u64) -> String {
    const UNITS: &[&str] = &["B", "KiB", "MiB", "GiB", "TiB"];
    let mut size = bytes as f64;
    let mut unit_idx = 0;
    while size >= 1024.0 && unit_idx < UNITS.len() - 1 {
        size /= 1024.0;
        unit_idx += 1;
    }
    format!("{:.2} {}", size, UNITS[unit_idx])
}

pub fn display_receiver_summary(start: Instant, files_completed: Arc<AtomicU64>) {
    let elapsed = start.elapsed();
    let files_count = files_completed.load(Ordering::Relaxed);

    anstream::println!(
        "\n{} {} file(s) received in {:.1}s",
        style_text(GREEN, "✓ Receiver session ended:"),
        style_text(CYAN, files_count.to_string().as_str()),
        elapsed.as_secs_f64()
    );

    tracing::info!(
        target: "tensou::cli",
        files = files_count,
        duration_secs = elapsed.as_secs_f64(),
        "Receiver session ended"
    );
}
