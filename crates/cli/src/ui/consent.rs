use std::{io::Write, net::SocketAddr};

use tensou_core::protocol::SenderInfo;

use crate::ui::style::{CYAN, GREEN, YELLOW, style_text};

pub async fn display(
    auto_accept: bool,
    sender_info: &SenderInfo,
    peer: &SocketAddr,
    job_name: &str,
) -> bool {
    if auto_accept {
        tracing::info!(
            target: "tensou::cli",
            "Auto-accepting transfer from {} ({})",
            sender_info.display_name,
            peer
        );
        anstream::println!();
        anstream::print!("{}", style_text(GREEN, "Incoming transfer from"));
        anstream::print!(" ");
        anstream::print!("{}", style_text(CYAN, sender_info.display_name.as_str()));
        anstream::print!(" ({})", peer);
        anstream::print!(" ");
        anstream::println!("{}", style_text(YELLOW, "auto-accepting"));
        return true;
    }

    let job_name = job_name.to_string();
    let sender_info = sender_info.clone();
    let peer_str = peer.to_string();

    match tokio::task::spawn_blocking(move || {
        anstream::println!();
        anstream::print!("{}", style_text(GREEN, "Incoming transfer from"));
        anstream::print!(" ");
        anstream::print!("{}", style_text(CYAN, sender_info.display_name.as_str()));
        anstream::println!(" ({})", peer_str);
        anstream::stdout().flush()?;
        let prompt = format!(
            "{} {}?",
            style_text(GREEN, "Accept"),
            style_text(CYAN, &format!("'{}'", job_name))
        );
        inquire::Confirm::new(&prompt).with_default(false).prompt()
    })
    .await
    {
        Ok(Ok(accepted)) => accepted,
        _ => false,
    }
}
