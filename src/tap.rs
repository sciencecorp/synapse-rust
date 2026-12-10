use std::time::Duration;

use bytes::Bytes;
use zeromq::{PubSocket, Socket, SocketRecv, SocketSend, SubSocket, ZmqMessage};

use crate::api::{TapConnection, TapType};
use crate::{Device, Error, Result};

enum TapSocket {
    /// A tap that produces data: we listen.
    Sub(SubSocket),
    /// A tap that consumes data: we publish to it.
    Pub(PubSocket),
}

/// A connection to one tap of a running signal chain.
///
/// A tap is a ZeroMQ endpoint a node exposes: most produce data (broadband
/// frames, spikes), some consume it (stimulation frames). Messages are
/// serialised protobufs; [`message_type`](Self::message_type) names the type
/// to decode them as.
///
/// ```no_run
/// # async fn run(device: synapse::Device) -> synapse::Result<()> {
/// use prost::Message;
/// use std::time::Duration;
///
/// let mut tap = synapse::Tap::connect(&device, "broadband_source_1").await?;
/// while let Some(bytes) = tap.read(Duration::from_secs(1)).await? {
///     let frame = synapse::api::BroadbandFrame::decode(bytes).unwrap();
///     println!("{} {}", frame.sequence_number, frame.frame_data.len());
/// }
/// # Ok(())
/// # }
/// ```
pub struct Tap {
    info: TapConnection,
    socket: TapSocket,
}

fn tap_error(e: zeromq::ZmqError) -> Error {
    Error::Tap(e.to_string())
}

/// The endpoint a tap advertises names the address the device bound, often
/// every interface. The port is what matters; the host is the device's.
fn rewrite_endpoint(endpoint: &str, device_host: &str) -> String {
    let Some((protocol, address)) = endpoint.split_once("://") else {
        return endpoint.to_owned();
    };
    let Some((_, port)) = address.rsplit_once(':') else {
        return endpoint.to_owned();
    };
    if device_host.contains(':') {
        format!("{protocol}://[{device_host}]:{port}")
    } else {
        format!("{protocol}://{device_host}:{port}")
    }
}

impl Tap {
    /// The taps the device currently offers. Same as [`Device::list_taps`].
    pub async fn list(device: &Device) -> Result<Vec<TapConnection>> {
        device.list_taps().await
    }

    /// Connects to the tap called `name`.
    pub async fn connect(device: &Device, name: &str) -> Result<Self> {
        let info = device
            .list_taps()
            .await?
            .into_iter()
            .find(|tap| tap.name == name)
            .ok_or_else(|| Error::Tap(format!("tap '{name}' not found")))?;
        let endpoint = rewrite_endpoint(&info.endpoint, device.host());

        let socket = if info.tap_type() == TapType::Consumer {
            let mut socket = PubSocket::new();
            socket.connect(&endpoint).await.map_err(tap_error)?;
            TapSocket::Pub(socket)
        } else {
            let mut socket = SubSocket::new();
            socket.connect(&endpoint).await.map_err(tap_error)?;
            socket.subscribe("").await.map_err(tap_error)?;
            TapSocket::Sub(socket)
        };
        Ok(Self { info, socket })
    }

    /// The tap's name.
    pub fn name(&self) -> &str {
        &self.info.name
    }

    /// The protobuf message this tap carries, e.g. `synapse.BroadbandFrame`.
    pub fn message_type(&self) -> &str {
        &self.info.message_type
    }

    /// The tap as the device described it.
    pub fn info(&self) -> &TapConnection {
        &self.info
    }

    /// Waits up to `timeout` for the next message. `None` means none came.
    pub async fn read(&mut self, timeout: Duration) -> Result<Option<Bytes>> {
        let TapSocket::Sub(socket) = &mut self.socket else {
            return Err(Error::Tap("read is not available for consumer taps".into()));
        };
        match tokio::time::timeout(timeout, socket.recv()).await {
            Err(_) => Ok(None),
            Ok(message) => {
                let message = message.map_err(tap_error)?;
                Ok(Some(message.get(0).cloned().unwrap_or_default()))
            }
        }
    }

    /// Sends a message to a consumer tap.
    pub async fn send(&mut self, data: impl Into<Bytes>) -> Result<()> {
        let TapSocket::Pub(socket) = &mut self.socket else {
            return Err(Error::Tap(
                "send is only available for consumer taps".into(),
            ));
        };
        socket
            .send(ZmqMessage::from(data.into()))
            .await
            .map_err(tap_error)
    }
}

#[cfg(test)]
mod tests {
    use super::rewrite_endpoint;

    #[test]
    fn endpoint_takes_the_device_host_and_keeps_the_port() {
        assert_eq!(
            rewrite_endpoint("tcp://0.0.0.0:5555", "10.0.0.5"),
            "tcp://10.0.0.5:5555"
        );
        assert_eq!(
            rewrite_endpoint("tcp://[::]:5555", "fe80::1"),
            "tcp://[fe80::1]:5555"
        );
        assert_eq!(rewrite_endpoint("inproc-name", "10.0.0.5"), "inproc-name");
    }
}
