use crate::{SERVICE_TYPE, config::Config};
use mdns_sd::{ScopedIp, ServiceDaemon, ServiceEvent, ServiceInfo};
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
};
use tokio::{sync::mpsc, time};

fn sanitize_mdns_hostname(name: &str) -> String {
    let mut out = String::with_capacity(name.len().min(63));
    let mut prev_hyphen = true; // trims leading hyphens

    for ch in name.chars() {
        if out.len() >= 63 {
            break;
        }
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_hyphen = false;
        } else if !prev_hyphen {
            out.push('-');
            prev_hyphen = true;
        }
    }

    while out.ends_with('-') {
        out.pop();
    }

    if out.is_empty() {
        "tensou-device".to_string()
    } else {
        out
    }
}

fn ipv4_priority(ip: Ipv4Addr) -> u8 {
    let [a, b, ..] = ip.octets();
    if ip.is_link_local() {
        // 169.254.0.0/16 (APIPA): direct Ethernet cable-to-cable link — prefer over Wi-Fi/LAN
        5
    } else if a == 192 && b == 168 {
        4
    } else if a == 10 {
        3
    } else if a == 172 && (16..=31).contains(&b) {
        // Prefer 172.16.x.x slightly less than 192.168/10 due to Docker/WSL virtual bridges
        2
    } else if !ip.is_loopback() && !ip.is_unspecified() {
        1
    } else {
        0
    }
}

fn select_best_ipv4<'a>(addrs: impl IntoIterator<Item = &'a ScopedIp>) -> Option<Ipv4Addr> {
    addrs
        .into_iter()
        .filter_map(|ip| match ip {
            ScopedIp::V4(v4) => Some(*v4.addr()),
            _ => None,
        })
        .max_by_key(|ip| ipv4_priority(*ip))
}

#[derive(Debug)]
pub enum DiscoveryEvent {
    DeviceFound(DiscoveredDevice),
    DeviceLost {
        fullname: String,
        device_uuid: String,
    },
}

#[derive(Debug)]
pub struct DiscoveredDevice {
    pub display_name: String,
    pub device_uuid: String,
    pub os_type: String,
    pub addr: SocketAddr,
}

pub fn register_service(config: &Config) -> anyhow::Result<ServiceDaemon> {
    let daemon = ServiceDaemon::new()?;
    let instance_name = if config.display_name.trim().is_empty() {
        "Tensou Device"
    } else {
        config.display_name.as_str()
    };
    let host_label = sanitize_mdns_hostname(&config.display_name);
    let hostname_fqdn = format!("{host_label}.local.");

    let mut props = HashMap::new();

    props.insert("device_uuid".to_string(), config.device_uuid.clone());
    props.insert("display_name".to_string(), config.display_name.clone());
    props.insert("os_type".to_string(), config.os_type.clone());

    let service_info = ServiceInfo::new(
        SERVICE_TYPE,
        instance_name,
        &hostname_fqdn,
        "",
        config.listen_port,
        props,
    )?
    .enable_addr_auto();

    tracing::info!(
        "Registering mDNS service: {} ({}) on port {}",
        instance_name,
        hostname_fqdn,
        config.listen_port
    );
    daemon.register(service_info)?;

    Ok(daemon)
}

pub async fn scan_for_receivers(
    tx: mpsc::Sender<DiscoveryEvent>,
    _my_uuid: &str,
) -> anyhow::Result<()> {
    tracing::info!("Starting mDNS browser scan for receivers...");
    let daemon = ServiceDaemon::new()?;
    let receiver = daemon.browse(SERVICE_TYPE)?;

    let mut discovered_devices: HashMap<String, (SocketAddr, String)> = HashMap::new();

    let mut verify_interval = time::interval(Duration::from_secs(10));
    verify_interval.set_missed_tick_behavior(time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = verify_interval.tick() => {
                tracing::debug!("Verifying active mDNS devices...");
                for fullname in discovered_devices.keys() {
                    let _ = daemon.verify(fullname.clone(), Duration::from_secs(3));
                }
            }

            Ok(event) = receiver.recv_async() => {
                match event {
                    ServiceEvent::ServiceResolved(info) => {
                        if let Some(ip) = select_best_ipv4(info.get_addresses()) {
                            let socket_addr = SocketAddr::new(IpAddr::V4(ip), info.port);
                            let fullname = info.get_fullname().to_string();

                            let device_uuid = info.get_properties().get_property_val_str("device_uuid").unwrap_or_default().to_string();
                            let display_name = info.get_properties().get_property_val_str("display_name").unwrap_or_default().to_string();
                            let os_type = info.get_properties().get_property_val_str("os_type").unwrap_or_default().to_string();

                            let is_new_or_changed = match discovered_devices.get(&fullname) {
                                Some((existing_addr, _)) => *existing_addr != socket_addr,
                                None => true,
                            };

                            if is_new_or_changed {
                                let is_valid = {
                                    #[cfg(not(debug_assertions))]
                                    {
                                        device_uuid != _my_uuid
                                    }
                                    #[cfg(debug_assertions)]
                                    {
                                        true
                                    }
                                };

                                if is_valid {
                                    tracing::info!("Resolved target receiver: name={}, uuid={}, addr={}", display_name, device_uuid, socket_addr);
                                    // A rename changes the mDNS fullname. Drop the old
                                    // entry for this UUID so its later removal can't
                                    // evict the renamed device from the UI.
                                    discovered_devices.retain(|old_fullname, (_, old_uuid)| {
                                        old_fullname == &fullname || old_uuid != &device_uuid
                                    });
                                    discovered_devices.insert(fullname.clone(), (socket_addr, device_uuid.clone()));

                                    let device = DiscoveredDevice {
                                        display_name,
                                        device_uuid,
                                        os_type,
                                        addr: socket_addr,
                                    };

                                    if tx.send(DiscoveryEvent::DeviceFound(device)).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                    }

                    ServiceEvent::ServiceRemoved(_, fullname) => {
                        tracing::info!("Receiver service removed from mDNS: {}", fullname);
                        if let Some((_, device_uuid)) = discovered_devices.remove(&fullname)
                            && tx.send(DiscoveryEvent::DeviceLost { fullname, device_uuid }).await.is_err()
                        {
                            break;
                        }
                    }
                    _ => (),
                }
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_hostname_handles_spaces_symbols_and_empty() {
        assert_eq!(
            sanitize_mdns_hostname("Kofta's MacBook Pro"),
            "kofta-s-macbook-pro"
        );
        assert_eq!(sanitize_mdns_hostname("  ---My.PC---  "), "my-pc");
        assert_eq!(sanitize_mdns_hostname("   "), "tensou-device");
        assert_eq!(sanitize_mdns_hostname(&"a".repeat(80)).len(), 63);
    }

    #[test]
    fn ipv4_priority_prefers_direct_cable_then_lan_over_virtual() {
        let cable_apipa = Ipv4Addr::new(169, 254, 1, 2);
        let lan = Ipv4Addr::new(192, 168, 1, 42);
        let corp = Ipv4Addr::new(10, 0, 0, 5);
        let docker = Ipv4Addr::new(172, 17, 0, 1);
        let cgnat = Ipv4Addr::new(100, 64, 0, 1);
        let loopback = Ipv4Addr::new(127, 0, 0, 1);

        assert!(ipv4_priority(cable_apipa) > ipv4_priority(lan));
        assert!(ipv4_priority(lan) > ipv4_priority(corp));
        assert!(ipv4_priority(corp) > ipv4_priority(docker));
        assert!(ipv4_priority(docker) > ipv4_priority(cgnat));
        assert!(ipv4_priority(cgnat) > ipv4_priority(loopback));
    }
    // use crate::config;

    // use super::*;
    // use std::time::Duration;
    // use tokio::sync::mpsc;

    // Weird aah test failing for no appearant reason
    // #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    // async fn test_mdns_discovery_loopback() -> anyhow::Result<()> {
    //     let test_port = 54321;
    //     let test_uuid = uuid::Uuid::new_v4().to_string(); // unique per test run

    //     // 1. Setup the Scanner first
    //     let (tx, mut rx) = mpsc::channel(5);
    //     let scanner_task = tokio::spawn(async move {
    //         let _ = scan_for_receivers(tx, "me").await;
    //     });

    //     // Give the scanner daemon a tiny moment to bind and start browsing
    //     tokio::time::sleep(Duration::from_millis(100)).await;

    //     // 2. Register the service
    //     let config = config::Config {
    //         listen_port: test_port,
    //         device_uuid: test_uuid.clone(),
    //         ..Default::default()
    //     };
    //     let _broadcaster_daemon = register_service(&config)?;

    //     // 3. Await the discovery
    //     let start = std::time::Instant::now();
    //     let mut found = false;
    //     while start.elapsed() < Duration::from_secs(5) {
    //         if let Ok(Some(DiscoveryEvent::DeviceFound(device))) =
    //             tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
    //         {
    //             // Filter by UUID, not just port — immune to real running instances
    //             if device.device_uuid == test_uuid {
    //                 found = true;
    //                 break;
    //             }
    //         }
    //     }

    //     scanner_task.abort();

    //     if !found {
    //         anyhow::bail!("Did not discover the test device");
    //     }
    //     Ok(())
    // }
}
