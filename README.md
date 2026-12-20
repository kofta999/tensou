<div align="center">
  <img src="assets/icon.png" alt="Tensou Logo" width="128" height="128" />
  <h1>Tensou</h1>
  <p>A fast and lightweight peer-to-peer file transfer utility for local networks, built with QUIC and Slint</p>
</div>

---

Tensou is a modern peer-to-peer file transfer utility designed for high-performance data migration over local networks. By leveraging the QUIC transport protocol, Tensou achieves near-line-rate speeds with low overhead, TLS 1.3 encryption, and robust recovery mechanisms. It offers both a graphical user interface and a developer-friendly command-line interface.

> **Security note:** Tensou is designed for trusted local networks, similar to Dukto. Although QUIC encrypts traffic in transit, Tensou does not currently authenticate peers or verify TLS certificates. Do not use it on untrusted or shared networks for sensitive data.

## Key Features

- **QUIC-Based Transport:** Utilizes UDP-based multiplexed connections to eliminate head-of-line blocking and optimize throughput on local networks.
- **mDNS Discovery:** Automatically scans and detects active Tensou devices on the local subnet without requiring manual IP entry.
- **File-Level Differential Sync:** Sync mode skips transmission for files that already exist at the destination with matching sizes and modified timestamps.
- **Resume Support:** Automatically saves state using bit-vector tracking, allowing paused or interrupted transfers to resume exactly where they left off.
- **Dual Interface:** Comes with a desktop graphical user interface built on Slint and a terminal command-line interface.

---

## Comparison with Other Tools

| Feature                 |       Tensou        |       LocalSend       |       Dukto        |
| :---------------------- | :-----------------: | :-------------------: | :----------------: |
| **Transport Protocol**  |     QUIC (UDP)      |   HTTP/HTTPS (TCP)    |     Custom TCP     |
| **Encryption**          | ✅ (TLS 1.3, unauth) |   ✅ (TLS 1.2/1.3)    |        None        |
| **Resume Support**      |   ✅ (Bit-vector)   |         None          |        None        |
| **Differential Sync**   | ✅ (Size and mtime) |         None          |        None        |
| **Automatic Discovery** |      ✅ (mDNS)      |       ✅ (mDNS)       | ✅ (UDP Broadcast) |
| **Resource Overhead**   |  Low (Native Rust)  | Medium (Flutter/Dart) |   Low (C++ / Qt)   |
| **Offline Operation**   |   ✅ (Local Only)   |    ✅ (Local Only)    |  ✅ (Local Only)   |

---

## Architecture Diagram

The diagram below outlines the interaction between the sender and receiver during a typical transfer workflow:

```mermaid
sequenceDiagram
    autonumber
    participant S as Sender (Host)
    participant R as Receiver (Client)

    Note over S,R: Discovery Phase
    S->>R: mDNS Broadcast Query
    R-->>S: mDNS Response (Host Info)

    Note over S,R: Handshake & Consent Phase
    S->>R: Establish QUIC Connection
    S->>R: Send Handshake Request (Manifest & Host Info)
    Note over R: Prompt user for consent
    R-->>S: Send Consent Byte (Accept / Reject)

    Note over S,R: State Synchronization Phase
    R->>R: Parse Manifest & Check Local Files (Size & mtime)
    R-->>S: Send Remote States (Bit-vectors of completed chunks)

    Note over S,R: Chunk Streaming Phase
    S->>S: Flatten tasks (Filter out already completed chunks)
    S->>R: Send remaining chunk count
    loop For each remaining chunk
        S->>R: Open QUIC Uni-directional Stream
        S->>R: Stream Chunk Header & Encrypted Data Block
        R->>R: Verify Hash & Write to Temporary Staging (.part)
    end

    Note over S,R: Finalization Phase
    R->>R: Move files from staging to destination
    R->>R: Restore original modified timestamps
    R->>S: Close Connection (Success / Finished)
```

---

## Screenshots

<p align="center">
  <img src="assets/screenshots/transfers.png" alt="Active Transfers" width="32%" />
  <img src="assets/screenshots/settings.png" alt="Settings Panel" width="32%" />
  <img src="assets/screenshots/send.png" alt="Send View" width="32%" />
</p>

---

## Installation

### Pre-built Binaries (Recommended)

You can download pre-built installers and standalone binaries for Linux x86_64 (AppImage or standalone binary) and Windows x86_64 (NSIS installer or standalone executable) directly from the [Releases](https://github.com/kofta999/tensou/releases) page.

macOS is not officially supported or tested yet. If an AppImage fails to launch on an older Linux distribution, try the standalone binary or build from source.

### From Source

Ensure you have Rust and Cargo installed (Rust 1.85 or later is required, because the workspace uses the 2024 edition).

```bash
# Clone the repository
git clone https://github.com/kofta999/tensou.git
cd tensou

# Build in release mode
cargo build --release
```

The compiled binaries will be available in `target/release/` (`tensou` on Linux, `tensou.exe` on Windows).

---

## Network Requirements

- Tensou transfers files over **QUIC on UDP port 6967** by default.
- Device discovery uses **mDNS/Bonjour multicast** on the local network.
- On first run, allow Tensou through your operating system firewall (Windows Defender Firewall may prompt you).
- If devices cannot discover each other (for example on guest Wi-Fi or networks that block multicast), use a direct IP connection (`--ip` on the CLI, or the direct IP option in the GUI).

---

## Usage

### Graphical User Interface (GUI)

To launch the desktop interface, run the binary without any arguments:

```bash
./target/release/tensou
```

### Command-Line Interface (CLI)

The CLI supports both sending and receiving files directly from the terminal.

#### Sending Files

Specify one or more files/folders to send. The CLI will automatically advertise the transfer on mDNS:

```bash
# Send a single file
tensou send path/to/file.zip

# Send multiple files and directories
tensou send folder1/ file2.txt

# Send to a specific IP address directly (bypasses discovery)
tensou send path/to/file.zip --ip 192.168.1.50
```

#### Receiving Files

Start the receiver daemon to listen for incoming transfer requests:

```bash
# Listen using default settings
tensou receive

# Listen and save files to a custom folder
tensou receive --output /path/to/save/directory

# Listen on a custom port
tensou receive --port 8080
```

---

## License

MIT. See [LICENSE](LICENSE).
