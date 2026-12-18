pub mod receiver {
    use crate::ui::style::{CYAN, GREEN, YELLOW, style_text};

    pub fn setup(auto_accept: bool, target_path: &str, port: u16) {
        anstream::println!("{}", style_text(GREEN, "Listening on port:"));
        anstream::print!(" ");
        anstream::println!("{}", style_text(CYAN, &port.to_string()));
        anstream::println!("{}", style_text(GREEN, "Saving files to:"));
        anstream::print!(" ");
        anstream::println!("{}", style_text(CYAN, target_path));
        if auto_accept {
            anstream::println!("{}", style_text(YELLOW, "Auto-accept:"));
            anstream::print!(" ");
            anstream::println!(
                "{}",
                style_text(CYAN, "on (all incoming transfers will be accepted)")
            );
        }
        anstream::println!(
            "{}",
            style_text(YELLOW, "   Waiting for incoming transfers...")
        );
        anstream::println!();
    }
}

pub mod sender {
    use crate::ui::style::{CYAN, GREEN, style_text};
    use std::net::SocketAddr;

    pub fn prepare_connect(display_name: &str) {
        anstream::println!("{}", style_text(GREEN, "Preparing to send:"));
        anstream::print!(" ");
        anstream::println!("{}", style_text(CYAN, display_name));
    }

    pub fn connecting(addr: &SocketAddr) {
        anstream::println!("{}", style_text(GREEN, "Connecting to:"));
        anstream::print!(" ");
        anstream::println!("{}", style_text(CYAN, addr.to_string().as_str()));
    }
}
