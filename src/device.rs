use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::codec::Streaming;
use tonic::transport::Endpoint;

use crate::api::synapse_device_client::SynapseDeviceClient;
use crate::api::{self, app_package_chunk, auth_event, query_request, query_response, StatusCode};
use crate::auth::{self, AuthChannel};
use crate::files::CHUNK_BYTES;
use crate::{Config, Error, Result};

/// The port a Synapse device serves its API on.
pub const DEFAULT_PORT: u16 = 647;

/// How a [`Device`] connects and identifies itself.
#[derive(Clone, Debug, Default)]
pub struct DeviceOptions {
    /// Pairing token to send. When `None`, the token stored for this device
    /// by an earlier [`Device::pair`] (or by `synapsectl pair`) is used, if
    /// there is one.
    pub token: Option<String>,
    /// Time limit for each call that returns a single answer. Streams and
    /// file transfers are not limited. `None` waits indefinitely.
    pub timeout: Option<Duration>,
    /// Where pairing tokens are stored, instead of
    /// [`auth::env_file_path`](crate::auth::env_file_path).
    pub token_file: Option<PathBuf>,
}

/// What [`Device::deploy`] reports while it works.
#[derive(Clone, Debug, PartialEq)]
pub enum DeployEvent {
    /// Bytes of the package sent so far, and its size.
    Progress { sent: u64, total: u64 },
    /// A message from the device about the installation.
    Status(String),
}

/// A connection to a Synapse device's control API.
///
/// Cheap to clone; clones share one connection. The connection is opened by
/// the first call, so building a `Device` never touches the network.
#[derive(Clone)]
pub struct Device {
    uri: String,
    host: String,
    port: u16,
    channel: AuthChannel,
    client: SynapseDeviceClient<AuthChannel>,
    timeout: Option<Duration>,
}

impl std::fmt::Debug for Device {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Device").field("uri", &self.uri).finish()
    }
}

/// Splits `"host"` or `"host:port"`. A bare IPv6 address has several colons
/// and no port; write `"[::1]:647"` to give it one.
fn parse_uri(uri: &str) -> Result<(String, u16)> {
    let invalid = || Error::InvalidUri(uri.to_owned());
    let uri = uri.trim();
    if uri.is_empty() || uri.contains("://") || uri.contains('/') {
        return Err(invalid());
    }
    if let Some(rest) = uri.strip_prefix('[') {
        let (host, port) = rest.split_once(']').ok_or_else(invalid)?;
        let port = match port.strip_prefix(':') {
            Some(port) => port.parse().map_err(|_| invalid())?,
            None if port.is_empty() => DEFAULT_PORT,
            None => return Err(invalid()),
        };
        return Ok((format!("[{host}]"), port));
    }
    match uri.matches(':').count() {
        0 => Ok((uri.to_owned(), DEFAULT_PORT)),
        1 => {
            let (host, port) = uri.split_once(':').unwrap();
            if host.is_empty() {
                return Err(invalid());
            }
            Ok((host.to_owned(), port.parse().map_err(|_| invalid())?))
        }
        _ => Ok((format!("[{uri}]"), DEFAULT_PORT)),
    }
}

fn check(status: api::Status) -> Result<api::Status> {
    match status.code() {
        StatusCode::KOk => Ok(status),
        code => Err(Error::Device {
            code,
            message: status.message,
        }),
    }
}

impl Device {
    /// Connects to the device at `uri`: `"host"` or `"host:port"`, with the
    /// port defaulting to [`DEFAULT_PORT`].
    ///
    /// Must be called within a Tokio runtime.
    pub fn new(uri: &str, options: DeviceOptions) -> Result<Self> {
        let (host, port) = parse_uri(uri)?;
        let endpoint = Endpoint::from_shared(format!("http://{host}:{port}"))
            .map_err(|_| Error::InvalidUri(uri.to_owned()))?;
        let token_file = options.token_file.unwrap_or_else(auth::env_file_path);
        let channel = AuthChannel::new(
            endpoint.connect_lazy(),
            options.token.as_deref(),
            token_file,
        );
        Ok(Self {
            uri: format!("{host}:{port}"),
            host: host
                .trim_start_matches('[')
                .trim_end_matches(']')
                .to_owned(),
            port,
            client: SynapseDeviceClient::new(channel.clone()),
            channel,
            timeout: options.timeout,
        })
    }

    /// The device's address as `host:port`.
    pub fn uri(&self) -> &str {
        &self.uri
    }

    /// The device's host name or address.
    pub fn host(&self) -> &str {
        &self.host
    }

    /// The port of the device's API.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The generated gRPC client, for calls this type has no wrapper for or
    /// that need different options. It sends the pairing token like every
    /// other call; [`DeviceOptions::timeout`] does not apply to it.
    pub fn rpc(&self) -> SynapseDeviceClient<AuthChannel> {
        self.client.clone()
    }

    /// A request for a call that returns one answer, with the time limit.
    pub(crate) fn unary_request<T>(&self, message: T) -> tonic::Request<T> {
        let mut request = tonic::Request::new(message);
        if let Some(timeout) = self.timeout {
            request.set_timeout(timeout);
        }
        request
    }

    /// Name, serial, status, peripherals and the current configuration.
    /// Works without pairing.
    pub async fn info(&self) -> Result<api::DeviceInfo> {
        Ok(self.rpc().info(self.unary_request(())).await?.into_inner())
    }

    /// Applies a signal chain. Fails with [`Error::Device`] if the device
    /// rejects it.
    pub async fn configure(&self, config: &Config) -> Result<api::Status> {
        let request = self.unary_request(config.to_proto());
        check(self.rpc().configure(request).await?.into_inner())
    }

    /// Starts the configured signal chain.
    pub async fn start(&self) -> Result<api::Status> {
        check(self.rpc().start(self.unary_request(())).await?.into_inner())
    }

    /// Stops the running signal chain.
    pub async fn stop(&self) -> Result<api::Status> {
        check(self.rpc().stop(self.unary_request(())).await?.into_inner())
    }

    /// Runs a query that has one answer. The answer carries its own
    /// `status`, which is returned as is.
    pub async fn query(&self, request: api::QueryRequest) -> Result<api::QueryResponse> {
        Ok(self
            .rpc()
            .query(self.unary_request(request))
            .await?
            .into_inner())
    }

    /// Runs a query that reports as it goes, such as an impedance sweep.
    pub async fn stream_query(
        &self,
        request: api::QueryRequest,
    ) -> Result<Streaming<api::StreamQueryResponse>> {
        let request = api::StreamQueryRequest {
            request: Some(request),
        };
        Ok(self.rpc().stream_query(request).await?.into_inner())
    }

    async fn checked_query(
        &self,
        query_type: query_request::QueryType,
        query: query_request::Query,
    ) -> Result<Option<query_response::Response>> {
        let response = self
            .query(api::QueryRequest {
                query_type: query_type as i32,
                query: Some(query),
            })
            .await?;
        if let Some(status) = response.status {
            check(status)?;
        }
        Ok(response.response)
    }

    /// The taps the running signal chain offers. See [`Tap`](crate::Tap).
    pub async fn list_taps(&self) -> Result<Vec<api::TapConnection>> {
        let response = self
            .checked_query(
                query_request::QueryType::KListTaps,
                query_request::Query::ListTapsQuery(api::ListTapsQuery {}),
            )
            .await?;
        Ok(match response {
            Some(query_response::Response::ListTapsResponse(r)) => r.taps,
            _ => Vec::new(),
        })
    }

    /// The device's settings and the schema of the keys it accepts.
    pub async fn get_settings(&self) -> Result<api::GetSettingsResponse> {
        let response = self
            .checked_query(
                query_request::QueryType::KGetSettings,
                query_request::Query::GetSettingsQuery(api::GetSettingsQuery {}),
            )
            .await?;
        Ok(match response {
            Some(query_response::Response::GetSettingsResponse(r)) => r,
            _ => api::GetSettingsResponse::default(),
        })
    }

    /// Changes the settings whose keys are present in `settings.values` and
    /// returns the settings as they now are.
    pub async fn update_device_settings(
        &self,
        settings: api::DeviceSettings,
    ) -> Result<api::DeviceSettings> {
        let request = self.unary_request(api::UpdateDeviceSettingsRequest {
            settings: Some(settings),
        });
        let response = self
            .rpc()
            .update_device_settings(request)
            .await?
            .into_inner();
        if let Some(status) = response.status {
            check(status)?;
        }
        Ok(response.updated_settings.unwrap_or_default())
    }

    /// Log entries the device has kept.
    pub async fn get_logs(&self, request: api::LogQueryRequest) -> Result<Vec<api::LogEntry>> {
        let response = self.rpc().get_logs(self.unary_request(request)).await?;
        Ok(response.into_inner().entries)
    }

    /// Log entries as the device writes them, at `min_level` and above.
    pub async fn tail_logs(&self, min_level: api::LogLevel) -> Result<Streaming<api::LogEntry>> {
        let request = api::TailLogsRequest {
            min_level: min_level as i32,
        };
        Ok(self.rpc().tail_logs(request).await?.into_inner())
    }

    /// The applications installed on the device.
    pub async fn list_apps(&self) -> Result<Vec<api::AppInfo>> {
        let request = self.unary_request(api::ListAppsRequest {});
        Ok(self.rpc().list_apps(request).await?.into_inner().apps)
    }

    /// Installs an application package (a `.deb`) on the device.
    ///
    /// `on_event` hears upload progress and the device's messages. Fails with
    /// [`Error::Device`] as soon as the device reports a step that did not
    /// succeed.
    pub async fn deploy(
        &self,
        package: impl AsRef<Path>,
        on_event: impl FnMut(DeployEvent) + Send,
    ) -> Result<()> {
        let package = package.as_ref();
        let name = package
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        // Package files are named name_version_architecture.deb.
        let version = name.split('_').nth(1).unwrap_or_default().to_owned();

        let mut file = tokio::fs::File::open(package).await?;
        let total = file.metadata().await?.len();
        let mut hasher = Sha256::new();
        let mut buf = vec![0u8; CHUNK_BYTES];
        loop {
            let n = file.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        let sha256_sum: String = hasher
            .finalize()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let mut file = tokio::fs::File::open(package).await?;

        // Both the sender and the reader of the device's answers report
        // through the one callback.
        let on_event = Mutex::new(on_event);
        let emit = |event| (on_event.lock().unwrap())(event);

        let (tx, rx) = mpsc::channel(4);
        let sender = async move {
            let chunk = |data| api::AppPackageChunk { data: Some(data) };
            let metadata = api::PackageMetadata {
                name,
                version,
                size: total,
                sha256_sum,
            };
            if tx
                .send(chunk(app_package_chunk::Data::Metadata(metadata)))
                .await
                .is_err()
            {
                return Ok(());
            }
            let mut sent = 0u64;
            loop {
                let n = file.read(&mut buf).await?;
                if n == 0 {
                    return Ok::<(), std::io::Error>(());
                }
                let data = app_package_chunk::Data::FileChunk(buf[..n].to_vec());
                if tx.send(chunk(data)).await.is_err() {
                    // The call ended early; its own result says why.
                    return Ok(());
                }
                sent += n as u64;
                emit(DeployEvent::Progress { sent, total });
            }
        };
        let mut client = self.rpc();
        let call = client.deploy_app(ReceiverStream::new(rx));
        tokio::pin!(sender, call);

        // The device may answer before the upload is finished, so the upload
        // keeps being driven while answers are awaited. A failed read of the
        // package returns from here, which drops and so cancels the call.
        let mut sending = true;
        let mut responses = loop {
            tokio::select! {
                response = &mut call => break response?.into_inner(),
                result = &mut sender, if sending => { result?; sending = false; }
            }
        };
        loop {
            tokio::select! {
                response = responses.message() => {
                    let Some(response) = response? else { return Ok(()) };
                    let code = response.status();
                    if code != StatusCode::KOk {
                        return Err(Error::Device { code, message: response.message });
                    }
                    emit(DeployEvent::Status(response.message));
                }
                result = &mut sender, if sending => { result?; sending = false; }
            }
        }
    }

    /// Asks the device to authorise this client. Works without pairing.
    ///
    /// The stream gives the challenge, a short code the device also shows on
    /// its screen, and then the result once a person there has compared the
    /// two and approved or denied. [`pair`](Self::pair) runs the whole
    /// exchange and stores the token.
    ///
    /// `label` tells the person at the device who is asking; `user@hostname`
    /// is the convention.
    pub async fn request_auth(&self, label: &str) -> Result<Streaming<api::AuthEvent>> {
        let request = api::AuthRequest {
            client_label: label.to_owned(),
        };
        Ok(self.rpc().request_auth(request).await?.into_inner())
    }

    /// Pairs with the device and returns the token.
    ///
    /// `on_challenge` is called with the code to show the user, who checks
    /// that the device shows the same one and approves there. On approval the
    /// token is stored for the device's serial (see [`auth`](crate::auth)), so
    /// later `Device`s find it by themselves, and this one starts sending it.
    /// Denial and expiry are [`Error::Pairing`].
    pub async fn pair(
        &self,
        label: &str,
        on_challenge: impl FnOnce(&api::AuthChallenge) + Send,
    ) -> Result<String> {
        let info = self.info().await?;
        if info.serial.is_empty() {
            return Err(Error::Pairing(
                "the device did not report a serial number".into(),
            ));
        }
        let unexpected = || Error::Pairing("unexpected response from the device".into());

        let mut events = self.request_auth(label).await?;
        match events.message().await?.and_then(|e| e.event) {
            Some(auth_event::Event::Challenge(challenge)) => on_challenge(&challenge),
            _ => return Err(unexpected()),
        }
        let result = match events.message().await?.and_then(|e| e.event) {
            Some(auth_event::Event::Result(result)) => result,
            _ => return Err(unexpected()),
        };
        if !result.granted {
            return Err(Error::Pairing(if result.reason.is_empty() {
                "denied".into()
            } else {
                result.reason
            }));
        }
        if result.token.is_empty() {
            return Err(unexpected());
        }
        auth::save_token_to(
            self.channel.token_file(),
            &info.serial,
            &info.name,
            &result.token,
        )?;
        self.channel.set_token(Some(&result.token)).await;
        Ok(result.token)
    }

    /// Revokes this client's own token on the device, and stops sending it.
    /// The stored copy is left alone; see [`unpair`](Self::unpair).
    pub async fn revoke_auth(&self) -> Result<()> {
        let request = self.unary_request(api::RevokeAuthRequest {});
        self.rpc().revoke_auth(request).await?;
        self.channel.set_token(None).await;
        Ok(())
    }

    /// Undoes [`pair`](Self::pair): revokes this client's token on the device
    /// and forgets the stored copy.
    ///
    /// A device that no longer accepts the token has nothing left to revoke,
    /// so the stored copy is forgotten then too. After any other failure it
    /// is kept: without it this client could not revoke itself later.
    pub async fn unpair(&self) -> Result<()> {
        let info = self.info().await?;
        match self.revoke_auth().await {
            Err(error) if error.rpc_code() == Some(tonic::Code::Unauthenticated) => {
                self.channel.set_token(None).await;
            }
            result => result?,
        }
        if !info.serial.is_empty() {
            auth::remove_token_from(self.channel.token_file(), &info.serial)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_addresses() {
        let ok = |uri: &str| parse_uri(uri).unwrap();
        assert_eq!(ok("10.0.0.5"), ("10.0.0.5".into(), 647));
        assert_eq!(ok("10.0.0.5:50051"), ("10.0.0.5".into(), 50051));
        assert_eq!(ok("scifi.local"), ("scifi.local".into(), 647));
        assert_eq!(ok("fe80::1"), ("[fe80::1]".into(), 647));
        assert_eq!(ok("[::1]"), ("[::1]".into(), 647));
        assert_eq!(ok("[::1]:700"), ("[::1]".into(), 700));
        for bad in ["", ":647", "host:port", "host:99999", "http://host", "[::1"] {
            assert!(
                matches!(parse_uri(bad), Err(Error::InvalidUri(_))),
                "{bad:?}"
            );
        }
    }

    #[tokio::test]
    async fn construction_does_not_connect() {
        // Nothing listens here; only a call would notice.
        let device = Device::new("127.0.0.1:1", DeviceOptions::default()).unwrap();
        assert_eq!(device.uri(), "127.0.0.1:1");
        assert_eq!(device.host(), "127.0.0.1");
        assert_eq!(device.port(), 1);
        let v6 = Device::new("::1", DeviceOptions::default()).unwrap();
        assert_eq!((v6.uri(), v6.host()), ("[::1]:647", "::1"));
    }
}
