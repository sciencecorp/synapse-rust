//! Finding devices on the local network.
//!
//! Devices announce themselves about once a second with a UDP broadcast to
//! port 6470: `ID <serial> <capability> <port> <name>`.

use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::UdpSocket;

/// The UDP port devices announce themselves on.
pub const BROADCAST_PORT: u16 = 6470;

/// One device's announcement.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct DeviceAdvertisement {
    /// The address the announcement came from.
    pub host: String,
    /// The port of the device's API.
    pub port: u16,
    /// What the device is, e.g. `SYN2.6.1`.
    pub capability: String,
    pub name: String,
    pub serial: String,
}

impl DeviceAdvertisement {
    /// The `host:port` to give [`Device::new`](crate::Device::new).
    pub fn uri(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }

    fn parse(host: String, datagram: &[u8]) -> Option<Self> {
        let text = std::str::from_utf8(datagram).ok()?;
        let fields: Vec<&str> = text.split_whitespace().collect();
        let [id, serial, capability, port, name] = fields[..] else {
            return None;
        };
        if id != "ID" {
            return None;
        }
        Some(Self {
            host,
            port: port.parse().ok()?,
            capability: capability.to_owned(),
            name: name.to_owned(),
            serial: serial.to_owned(),
        })
    }
}

/// Listens for announcements and reports each device once.
///
/// ```no_run
/// # async fn run() -> std::io::Result<()> {
/// let mut discovery = synapse::Discovery::bind()?;
/// loop {
///     let device = discovery.next().await?;
///     println!("{} at {}", device.name, device.uri());
/// }
/// # }
/// ```
pub struct Discovery {
    socket: UdpSocket,
    seen: Vec<DeviceAdvertisement>,
}

impl Discovery {
    /// Starts listening on [`BROADCAST_PORT`]. Must be called within a Tokio
    /// runtime.
    pub fn bind() -> std::io::Result<Self> {
        Self::bind_port(BROADCAST_PORT)
    }

    /// Starts listening on another port; 0 picks a free one.
    pub fn bind_port(port: u16) -> std::io::Result<Self> {
        let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
        // Shared, so several clients on one machine can all listen.
        socket.set_reuse_address(true)?;
        #[cfg(all(unix, not(any(target_os = "solaris", target_os = "illumos"))))]
        socket.set_reuse_port(true)?;
        socket.set_nonblocking(true)?;
        socket.bind(&SocketAddr::from((Ipv4Addr::UNSPECIFIED, port)).into())?;
        Ok(Self {
            socket: UdpSocket::from_std(socket.into())?,
            seen: Vec::new(),
        })
    }

    /// The address this listens on.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    /// Waits for a device that has not been reported yet.
    pub async fn next(&mut self) -> std::io::Result<DeviceAdvertisement> {
        let mut buf = [0u8; 1024];
        loop {
            let (len, from) = self.socket.recv_from(&mut buf).await?;
            let Some(device) = DeviceAdvertisement::parse(from.ip().to_string(), &buf[..len])
            else {
                continue;
            };
            if !self.seen.contains(&device) {
                self.seen.push(device.clone());
                return Ok(device);
            }
        }
    }
}

/// Listens for `timeout` and returns the devices that announced themselves.
pub async fn discover(timeout: Duration) -> std::io::Result<Vec<DeviceAdvertisement>> {
    collect(Discovery::bind()?, timeout).await
}

async fn collect(
    mut discovery: Discovery,
    timeout: Duration,
) -> std::io::Result<Vec<DeviceAdvertisement>> {
    let deadline = tokio::time::Instant::now() + timeout;
    while let Ok(found) = tokio::time::timeout_at(deadline, discovery.next()).await {
        found?;
    }
    Ok(discovery.seen)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_announcements() {
        let parse = |s: &str| DeviceAdvertisement::parse("10.0.0.5".into(), s.as_bytes());
        let device = parse("ID NYX-0042 SYN2.6.1 647 sci-fi-1234").unwrap();
        assert_eq!(device.serial, "NYX-0042");
        assert_eq!(device.capability, "SYN2.6.1");
        assert_eq!(device.port, 647);
        assert_eq!(device.name, "sci-fi-1234");
        assert_eq!(device.uri(), "10.0.0.5:647");

        for bad in [
            "",
            "HELLO a b 647 c",
            "ID a b 647",
            "ID a b 647 c d",
            "ID a b port c",
            "ID a b 70000 c",
        ] {
            assert_eq!(parse(bad), None, "{bad:?}");
        }
        assert_eq!(DeviceAdvertisement::parse("h".into(), &[0xff, 0xfe]), None);
    }

    #[tokio::test]
    async fn collects_each_device_once() {
        let discovery = Discovery::bind_port(0).unwrap();
        let port = discovery.local_addr().unwrap().port();

        let sender = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        for datagram in [
            "ID S1 SYN2.6.1 647 one",
            "not an announcement",
            "ID S1 SYN2.6.1 647 one",
            "ID S2 SYN2.6.1 50051 two",
        ] {
            sender
                .send_to(datagram.as_bytes(), ("127.0.0.1", port))
                .await
                .unwrap();
        }

        let devices = collect(discovery, Duration::from_millis(300))
            .await
            .unwrap();
        let found: Vec<_> = devices.iter().map(|d| (d.name.as_str(), d.uri())).collect();
        assert_eq!(
            found,
            [
                ("one", "127.0.0.1:647".to_owned()),
                ("two", "127.0.0.1:50051".to_owned())
            ]
        );
    }
}
