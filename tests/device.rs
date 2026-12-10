//! `Device` against an in-process fake of the device's gRPC service.

use std::collections::HashMap;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use synapse::api::synapse_device_server::{SynapseDevice, SynapseDeviceServer};
use synapse::api::{self, app_package_chunk, auth_event, query_response, StatusCode};
use synapse::{
    auth, Config, DeployEvent, Device, DeviceOptions, DownloadOptions, Error, Node, Stamp,
};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};

type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

#[derive(Default)]
struct State {
    /// Every call, with the authorization header it carried.
    calls: Vec<(&'static str, Option<String>)>,
    serial: String,
    /// Returned by Configure, Start and Stop.
    status: api::Status,
    configured: Option<api::DeviceConfiguration>,
    files: HashMap<String, Vec<u8>>,
    /// (path, offset) of every ReadFile.
    reads: Vec<(String, u64)>,
    /// Cut the next ReadFile off with an error after this many bytes.
    fail_read_after: Option<usize>,
    /// Every WriteFile message as (path, data length).
    writes: Vec<(String, usize)>,
    deployed: Vec<api::AppPackageChunk>,
    deploy_answers: Vec<api::AppDeployResponse>,
    auth_events: Vec<api::AuthEvent>,
    auth_labels: Vec<String>,
    taps: Vec<api::TapConnection>,
    /// Fail this many Info calls before answering.
    fail_infos: usize,
    /// Refuse RevokeAuth with this code.
    revoke_error: Option<tonic::Code>,
}

#[derive(Clone, Default)]
struct Fake(Arc<Mutex<State>>);

impl Fake {
    fn record<T>(&self, method: &'static str, request: &Request<T>) {
        let header = request
            .metadata()
            .get("authorization")
            .map(|v| v.to_str().unwrap().to_owned());
        self.0.lock().unwrap().calls.push((method, header));
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.0.lock().unwrap()
    }

    /// The authorization header of each call to `method`.
    fn auth_of(&self, method: &str) -> Vec<Option<String>> {
        let state = self.state();
        let calls = state.calls.iter().filter(|(m, _)| *m == method);
        calls.map(|(_, header)| header.clone()).collect()
    }

    fn count(&self, method: &str) -> usize {
        self.auth_of(method).len()
    }
}

fn stream_of<T: Send + 'static>(items: Vec<Result<T, Status>>) -> BoxStream<T> {
    Box::pin(tokio_stream::iter(items))
}

#[tonic::async_trait]
impl SynapseDevice for Fake {
    async fn info(&self, request: Request<()>) -> Result<Response<api::DeviceInfo>, Status> {
        self.record("Info", &request);
        {
            let mut state = self.state();
            if state.fail_infos > 0 {
                state.fail_infos -= 1;
                return Err(Status::unavailable("not yet"));
            }
        }
        Ok(Response::new(api::DeviceInfo {
            name: "sci-fi-1234".into(),
            serial: self.state().serial.clone(),
            ..Default::default()
        }))
    }

    async fn configure(
        &self,
        request: Request<api::DeviceConfiguration>,
    ) -> Result<Response<api::Status>, Status> {
        self.record("Configure", &request);
        let mut state = self.state();
        state.configured = Some(request.into_inner());
        Ok(Response::new(state.status.clone()))
    }

    async fn start(&self, request: Request<()>) -> Result<Response<api::Status>, Status> {
        self.record("Start", &request);
        Ok(Response::new(self.state().status.clone()))
    }

    async fn stop(&self, request: Request<()>) -> Result<Response<api::Status>, Status> {
        self.record("Stop", &request);
        Ok(Response::new(self.state().status.clone()))
    }

    async fn query(
        &self,
        request: Request<api::QueryRequest>,
    ) -> Result<Response<api::QueryResponse>, Status> {
        self.record("Query", &request);
        let taps = self.state().taps.clone();
        Ok(Response::new(api::QueryResponse {
            status: Some(api::Status::default()),
            data: vec![],
            response: Some(query_response::Response::ListTapsResponse(
                api::ListTapsResponse { taps },
            )),
        }))
    }

    type StreamQueryStream = BoxStream<api::StreamQueryResponse>;
    async fn stream_query(
        &self,
        request: Request<api::StreamQueryRequest>,
    ) -> Result<Response<Self::StreamQueryStream>, Status> {
        self.record("StreamQuery", &request);
        let answer = |timestamp_ns| {
            Ok(api::StreamQueryResponse {
                timestamp_ns,
                ..Default::default()
            })
        };
        Ok(Response::new(stream_of(vec![answer(1), answer(2)])))
    }

    type DeployAppStream = BoxStream<api::AppDeployResponse>;
    async fn deploy_app(
        &self,
        request: Request<Streaming<api::AppPackageChunk>>,
    ) -> Result<Response<Self::DeployAppStream>, Status> {
        self.record("DeployApp", &request);
        let mut chunks = request.into_inner();
        while let Some(chunk) = chunks.message().await? {
            self.state().deployed.push(chunk);
        }
        let answers = self.state().deploy_answers.clone();
        Ok(Response::new(stream_of(
            answers.into_iter().map(Ok).collect(),
        )))
    }

    async fn list_apps(
        &self,
        request: Request<api::ListAppsRequest>,
    ) -> Result<Response<api::ListAppsResponse>, Status> {
        self.record("ListApps", &request);
        Ok(Response::new(api::ListAppsResponse::default()))
    }

    async fn list_files(
        &self,
        request: Request<api::ListFilesRequest>,
    ) -> Result<Response<api::ListFilesResponse>, Status> {
        self.record("ListFiles", &request);
        let state = self.state();
        let mut files: Vec<_> = state
            .files
            .iter()
            .map(|(path, data)| api::list_files_response::File {
                path: path.clone(),
                size_bytes: data.len() as u64,
                modified: 1700,
                ..Default::default()
            })
            .collect();
        files.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(Response::new(api::ListFilesResponse { files }))
    }

    async fn write_file(
        &self,
        request: Request<Streaming<api::WriteFileRequest>>,
    ) -> Result<Response<api::WriteFileResponse>, Status> {
        self.record("WriteFile", &request);
        let mut messages = request.into_inner();
        let mut path = String::new();
        let mut data = Vec::new();
        while let Some(message) = messages.message().await? {
            let mut state = self.state();
            state
                .writes
                .push((message.path.clone(), message.data.len()));
            if state.writes.len() == 1 || path.is_empty() {
                path = message.path;
            }
            data.extend(message.data);
        }
        let bytes_written = data.len() as u64;
        self.state().files.insert(path.clone(), data);
        Ok(Response::new(api::WriteFileResponse {
            path,
            bytes_written,
        }))
    }

    type ReadFileStream = BoxStream<api::ReadFileResponse>;
    async fn read_file(
        &self,
        request: Request<api::ReadFileRequest>,
    ) -> Result<Response<Self::ReadFileStream>, Status> {
        self.record("ReadFile", &request);
        let request = request.into_inner();
        let mut state = self.state();
        state
            .reads
            .push((request.path.clone(), request.start_offset_bytes));
        let data = state
            .files
            .get(&request.path)
            .ok_or_else(|| Status::not_found("no such file"))?;
        let start = request.start_offset_bytes as usize;
        if start > data.len() {
            return Err(Status::out_of_range("offset is past the end of the file"));
        }
        let file_size_bytes = data.len() as u64;
        let mut sent = 0;
        let mut items = Vec::new();
        // Small chunks, so a download takes several messages.
        for chunk in data[start..].chunks(4) {
            if state.fail_read_after.is_some_and(|limit| sent >= limit) {
                items.push(Err(Status::unavailable("connection lost")));
                break;
            }
            items.push(Ok(api::ReadFileResponse {
                path: request.path.clone(),
                data: chunk.to_vec(),
                start_offset_bytes: (start + sent) as u64,
                file_size_bytes,
            }));
            sent += chunk.len();
        }
        state.fail_read_after = None;
        Ok(Response::new(stream_of(items)))
    }

    async fn delete_file(
        &self,
        request: Request<api::DeleteFileRequest>,
    ) -> Result<Response<api::DeleteFileResponse>, Status> {
        self.record("DeleteFile", &request);
        let path = request.into_inner().path;
        let found = self.state().files.remove(&path).is_some();
        let status_code = if found {
            StatusCode::KOk
        } else {
            StatusCode::KUndefinedError
        };
        Ok(Response::new(api::DeleteFileResponse {
            path,
            status_code: status_code as i32,
        }))
    }

    async fn get_logs(
        &self,
        request: Request<api::LogQueryRequest>,
    ) -> Result<Response<api::LogQueryResponse>, Status> {
        self.record("GetLogs", &request);
        Ok(Response::new(api::LogQueryResponse::default()))
    }

    type TailLogsStream = BoxStream<api::LogEntry>;
    async fn tail_logs(
        &self,
        request: Request<api::TailLogsRequest>,
    ) -> Result<Response<Self::TailLogsStream>, Status> {
        self.record("TailLogs", &request);
        Ok(Response::new(stream_of(vec![Ok(api::LogEntry {
            message: "hello".into(),
            ..Default::default()
        })])))
    }

    async fn update_device_settings(
        &self,
        request: Request<api::UpdateDeviceSettingsRequest>,
    ) -> Result<Response<api::UpdateDeviceSettingsResponse>, Status> {
        self.record("UpdateDeviceSettings", &request);
        Ok(Response::new(api::UpdateDeviceSettingsResponse {
            status: Some(self.state().status.clone()),
            updated_settings: request.into_inner().settings,
        }))
    }

    type RequestAuthStream = BoxStream<api::AuthEvent>;
    async fn request_auth(
        &self,
        request: Request<api::AuthRequest>,
    ) -> Result<Response<Self::RequestAuthStream>, Status> {
        self.record("RequestAuth", &request);
        let mut state = self.state();
        state.auth_labels.push(request.into_inner().client_label);
        let events = state.auth_events.clone();
        Ok(Response::new(stream_of(
            events.into_iter().map(Ok).collect(),
        )))
    }

    async fn revoke_auth(
        &self,
        request: Request<api::RevokeAuthRequest>,
    ) -> Result<Response<api::RevokeAuthResponse>, Status> {
        self.record("RevokeAuth", &request);
        if let Some(code) = self.state().revoke_error {
            return Err(Status::new(code, "refused"));
        }
        Ok(Response::new(api::RevokeAuthResponse {}))
    }
}

struct Harness {
    fake: Fake,
    uri: String,
    dir: tempfile::TempDir,
}

impl Harness {
    async fn start() -> Self {
        let fake = Fake::default();
        fake.state().serial = "NYX-0042".into();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = listener.local_addr().unwrap().to_string();
        let service = SynapseDeviceServer::new(fake.clone());
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        Self {
            fake,
            uri,
            dir: tempfile::tempdir().unwrap(),
        }
    }

    fn token_file(&self) -> PathBuf {
        self.dir.path().join("scifi-env")
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// A device that never sees the real `~/.scifi-env`.
    fn device(&self, token: Option<&str>) -> Device {
        let options = DeviceOptions {
            token: token.map(str::to_owned),
            token_file: Some(self.token_file()),
            ..Default::default()
        };
        Device::new(&self.uri, options).unwrap()
    }
}

fn bearer(token: &str) -> Option<String> {
    Some(format!("Bearer {token}"))
}

fn challenge() -> api::AuthEvent {
    api::AuthEvent {
        event: Some(auth_event::Event::Challenge(api::AuthChallenge {
            code: "4821".into(),
            expires_in_sec: 60,
        })),
    }
}

fn result(granted: bool, token: &str, reason: &str) -> api::AuthEvent {
    api::AuthEvent {
        event: Some(auth_event::Event::Result(api::AuthResult {
            granted,
            token: token.into(),
            reason: reason.into(),
        })),
    }
}

fn tap(name: &str, endpoint: &str, tap_type: api::TapType) -> api::TapConnection {
    api::TapConnection {
        name: name.into(),
        endpoint: endpoint.into(),
        message_type: "synapse.BroadbandFrame".into(),
        tap_type: tap_type as i32,
    }
}

#[tokio::test]
async fn explicit_token_goes_on_gated_calls_only() {
    let h = Harness::start().await;
    let device = h.device(Some("f3a9c1"));

    device.info().await.unwrap();
    device.start().await.unwrap();
    device.list_apps().await.unwrap();
    drop(device.request_auth("me@host").await.unwrap());
    drop(device.tail_logs(api::LogLevel::Info).await.unwrap());
    // The generated client goes through the same channel.
    device.rpc().stop(()).await.unwrap();

    assert_eq!(h.fake.auth_of("Info"), [None]);
    assert_eq!(h.fake.auth_of("RequestAuth"), [None]);
    assert_eq!(h.fake.auth_of("Start"), [bearer("f3a9c1")]);
    assert_eq!(h.fake.auth_of("ListApps"), [bearer("f3a9c1")]);
    assert_eq!(h.fake.auth_of("TailLogs"), [bearer("f3a9c1")]);
    assert_eq!(h.fake.auth_of("Stop"), [bearer("f3a9c1")]);
}

#[tokio::test]
async fn stored_token_is_looked_up_once_by_serial() {
    let h = Harness::start().await;
    auth::save_token_to(&h.token_file(), "OTHER-1", "other", "wrong").unwrap();
    auth::save_token_to(&h.token_file(), "NYX-0042", "sci-fi-1234", "stored").unwrap();
    let device = h.device(None);

    device.start().await.unwrap();
    device.stop().await.unwrap();
    device.clone().start().await.unwrap();

    assert_eq!(
        h.fake.auth_of("Start"),
        [bearer("stored"), bearer("stored")]
    );
    assert_eq!(h.fake.auth_of("Stop"), [bearer("stored")]);
    // One Info call to learn the serial, itself without a token.
    assert_eq!(h.fake.auth_of("Info"), [None]);
}

#[tokio::test]
async fn no_stored_tokens_means_no_lookup() {
    let h = Harness::start().await;
    let device = h.device(None);
    device.start().await.unwrap();
    assert_eq!(h.fake.auth_of("Start"), [None]);
    assert_eq!(h.fake.count("Info"), 0);
}

#[tokio::test]
async fn unknown_serial_sends_no_token() {
    let h = Harness::start().await;
    auth::save_token_to(&h.token_file(), "OTHER-1", "other", "wrong").unwrap();
    let device = h.device(None);
    device.start().await.unwrap();
    device.start().await.unwrap();
    assert_eq!(h.fake.auth_of("Start"), [None, None]);
    assert_eq!(h.fake.count("Info"), 1);
}

#[tokio::test]
async fn device_status_becomes_an_error() {
    let h = Harness::start().await;
    let device = h.device(None);

    let mut config = Config::new();
    let source = config
        .add(Node::broadband_source(api::BroadbandSourceConfig {
            peripheral_id: 100,
            ..Default::default()
        }))
        .unwrap();
    let binner = config.add(Node::spike_binner(Default::default())).unwrap();
    config.connect(source, binner).unwrap();

    let status = device.configure(&config).await.unwrap();
    assert_eq!(status.code(), StatusCode::KOk);
    assert_eq!(h.fake.state().configured, Some(config.to_proto()));

    h.fake.state().status = api::Status {
        code: StatusCode::KInvalidConfiguration as i32,
        message: "no such peripheral".into(),
        ..Default::default()
    };
    for result in [
        device.configure(&config).await,
        device.start().await,
        device.stop().await,
    ] {
        match result {
            Err(Error::Device { code, message }) => {
                assert_eq!(code, StatusCode::KInvalidConfiguration);
                assert_eq!(message, "no such peripheral");
            }
            other => panic!("expected a device error, got {other:?}"),
        }
    }
    assert!(matches!(
        device.update_device_settings(Default::default()).await,
        Err(Error::Device { .. })
    ));
}

#[tokio::test]
async fn unreachable_device_is_an_rpc_error() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let uri = listener.local_addr().unwrap().to_string();
    drop(listener);
    let device = Device::new(&uri, DeviceOptions::default()).unwrap();
    let error = device.info().await.unwrap_err();
    assert_eq!(error.rpc_code(), Some(tonic::Code::Unavailable));
}

#[tokio::test]
async fn pairing_stores_and_uses_the_token() {
    let h = Harness::start().await;
    h.fake.state().auth_events = vec![challenge(), result(true, "granted-token", "")];
    let device = h.device(None);

    let mut shown = None;
    let token = device
        .pair("me@host", |c| {
            shown = Some((c.code.clone(), c.expires_in_sec))
        })
        .await
        .unwrap();

    assert_eq!(token, "granted-token");
    assert_eq!(shown, Some(("4821".to_owned(), 60)));
    assert_eq!(h.fake.state().auth_labels, ["me@host"]);
    assert_eq!(h.fake.auth_of("RequestAuth"), [None]);
    let stored = auth::load_tokens_from(&h.token_file());
    assert_eq!(stored["NYX-0042"].name, "sci-fi-1234");
    assert_eq!(stored["NYX-0042"].token, "granted-token");

    // This device uses it from now on, and so does a new one.
    device.start().await.unwrap();
    h.device(None).start().await.unwrap();
    assert_eq!(
        h.fake.auth_of("Start"),
        [bearer("granted-token"), bearer("granted-token")]
    );
}

#[tokio::test]
async fn refused_pairing_stores_nothing() {
    let h = Harness::start().await;
    let device = h.device(None);

    h.fake.state().auth_events = vec![challenge(), result(false, "", "timed out")];
    match device.pair("me@host", |_| {}).await {
        Err(Error::Pairing(reason)) => assert_eq!(reason, "timed out"),
        other => panic!("expected a pairing error, got {other:?}"),
    }

    // A stream that ends, or starts with the wrong event, is not a grant.
    for events in [vec![], vec![challenge()], vec![result(true, "t", "")]] {
        h.fake.state().auth_events = events;
        assert!(matches!(
            device.pair("me@host", |_| {}).await,
            Err(Error::Pairing(_))
        ));
    }

    h.fake.state().serial = String::new();
    h.fake.state().auth_events = vec![challenge(), result(true, "t", "")];
    assert!(matches!(
        device.pair("me@host", |_| {}).await,
        Err(Error::Pairing(_))
    ));

    assert!(!h.token_file().exists());
}

#[tokio::test]
async fn unpair_revokes_and_forgets() {
    let h = Harness::start().await;
    auth::save_token_to(&h.token_file(), "NYX-0042", "sci-fi-1234", "stored").unwrap();
    let device = h.device(None);

    device.unpair().await.unwrap();
    device.start().await.unwrap();

    assert_eq!(h.fake.auth_of("RevokeAuth"), [bearer("stored")]);
    assert_eq!(h.fake.auth_of("Start"), [None]);
    assert!(auth::load_tokens_from(&h.token_file()).is_empty());
}

#[tokio::test]
async fn unpair_forgets_a_token_the_device_no_longer_accepts() {
    let h = Harness::start().await;
    auth::save_token_to(&h.token_file(), "NYX-0042", "sci-fi-1234", "stored").unwrap();
    h.fake.state().revoke_error = Some(tonic::Code::Unauthenticated);
    let device = h.device(None);

    device.unpair().await.unwrap();
    device.start().await.unwrap();

    assert_eq!(h.fake.auth_of("Start"), [None]);
    assert!(auth::load_tokens_from(&h.token_file()).is_empty());
}

#[tokio::test]
async fn unpair_keeps_the_token_when_revoking_fails() {
    let h = Harness::start().await;
    auth::save_token_to(&h.token_file(), "NYX-0042", "sci-fi-1234", "stored").unwrap();
    h.fake.state().revoke_error = Some(tonic::Code::Unavailable);
    let device = h.device(None);

    assert!(device.unpair().await.is_err());
    device.start().await.unwrap();

    assert_eq!(h.fake.auth_of("Start"), [bearer("stored")]);
    assert_eq!(auth::load_tokens_from(&h.token_file()).len(), 1);
}

#[tokio::test]
async fn failed_serial_lookup_is_tried_again() {
    let h = Harness::start().await;
    auth::save_token_to(&h.token_file(), "NYX-0042", "sci-fi-1234", "stored").unwrap();
    h.fake.state().fail_infos = 1;
    let device = h.device(None);

    device.start().await.unwrap();
    device.start().await.unwrap();
    device.start().await.unwrap();

    // The first call went out without a token; the lookup then succeeded
    // and was not repeated.
    assert_eq!(
        h.fake.auth_of("Start"),
        [None, bearer("stored"), bearer("stored")]
    );
    assert_eq!(h.fake.count("Info"), 2);
}

#[tokio::test]
async fn upload_sends_the_path_first_then_chunks() {
    let h = Harness::start().await;
    let device = h.device(None);
    let data: Vec<u8> = (0..synapse::CHUNK_BYTES * 2 + 1000)
        .map(|i| (i % 251) as u8)
        .collect();
    std::fs::write(h.path("local.bin"), &data).unwrap();

    let mut progress = Vec::new();
    let written = device
        .upload_file(h.path("local.bin"), "dir/remote.bin", |sent, total| {
            progress.push((sent, total))
        })
        .await
        .unwrap();

    let total = data.len() as u64;
    let chunk = synapse::CHUNK_BYTES;
    assert_eq!(written, total);
    assert_eq!(
        h.fake.state().writes,
        [
            ("dir/remote.bin".to_owned(), 0),
            (String::new(), chunk),
            (String::new(), chunk),
            (String::new(), 1000),
        ]
    );
    assert_eq!(
        progress,
        [
            (chunk as u64, total),
            (2 * chunk as u64, total),
            (total, total)
        ]
    );
    assert_eq!(h.fake.state().files["dir/remote.bin"], data);

    // An empty file is still created.
    std::fs::write(h.path("empty"), b"").unwrap();
    assert_eq!(
        device
            .upload_file(h.path("empty"), "empty", |_, _| {})
            .await
            .unwrap(),
        0
    );
    assert_eq!(h.fake.state().files["empty"], b"");

    assert!(matches!(
        device.upload_file(h.path("missing"), "x", |_, _| {}).await,
        Err(Error::Io(_))
    ));
}

#[tokio::test]
async fn download_writes_through_a_partial_file() {
    let h = Harness::start().await;
    let device = h.device(None);
    h.fake
        .state()
        .files
        .insert("rec.h5".into(), b"0123456789".to_vec());
    h.fake.state().files.insert("empty".into(), vec![]);
    let local = h.path("out/rec.h5");

    let mut progress = Vec::new();
    let mut on_progress = |written, total| progress.push((written, total));
    let written = device
        .download_file(
            "rec.h5",
            &local,
            DownloadOptions {
                stamp: Some(Stamp {
                    size: 10,
                    modified: 1700,
                }),
                progress: Some(&mut on_progress),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    assert_eq!(written, 10);
    assert_eq!(std::fs::read(&local).unwrap(), b"0123456789");
    assert_eq!(progress, [(4, 10), (8, 10), (10, 10)]);
    assert_eq!(h.fake.state().reads, [("rec.h5".to_owned(), 0)]);
    assert!(!h.path("out/rec.h5.partial").exists());
    assert!(!h.path("out/rec.h5.partial.json").exists());

    // The device sends no chunks for an empty file; it still has to exist.
    let empty = h.path("empty");
    assert_eq!(
        device
            .download_file("empty", &empty, Default::default())
            .await
            .unwrap(),
        0
    );
    assert_eq!(std::fs::read(&empty).unwrap(), b"");

    // A failure before any byte leaves nothing behind.
    let missing = h.path("missing");
    let error = device
        .download_file(
            "missing",
            &missing,
            DownloadOptions {
                stamp: Some(Stamp {
                    size: 1,
                    modified: 1,
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.rpc_code(), Some(tonic::Code::NotFound));
    assert!(!missing.exists());
    assert!(!h.path("missing.partial").exists());
    assert!(!h.path("missing.partial.json").exists());
}

#[tokio::test]
async fn interrupted_download_resumes_where_it_stopped() {
    let h = Harness::start().await;
    let device = h.device(None);
    h.fake
        .state()
        .files
        .insert("rec.h5".into(), b"0123456789".to_vec());
    let local = h.path("rec.h5");
    let stamp = Some(Stamp {
        size: 10,
        modified: 1700,
    });
    let options = || DownloadOptions {
        stamp,
        ..Default::default()
    };

    h.fake.state().fail_read_after = Some(8);
    let error = device
        .download_file("rec.h5", &local, options())
        .await
        .unwrap_err();
    assert_eq!(error.rpc_code(), Some(tonic::Code::Unavailable));
    assert!(!local.exists());
    assert_eq!(
        std::fs::read(h.path("rec.h5.partial")).unwrap(),
        b"01234567"
    );
    assert_eq!(
        std::fs::read_to_string(h.path("rec.h5.partial.json")).unwrap(),
        r#"{"modified":1700,"size":10}"#
    );

    assert_eq!(
        device
            .download_file("rec.h5", &local, options())
            .await
            .unwrap(),
        10
    );
    assert_eq!(std::fs::read(&local).unwrap(), b"0123456789");
    assert_eq!(
        h.fake.state().reads,
        [("rec.h5".to_owned(), 0), ("rec.h5".to_owned(), 8)]
    );
    assert!(!h.path("rec.h5.partial").exists());
    assert!(!h.path("rec.h5.partial.json").exists());
}

#[tokio::test]
async fn refused_restart_does_not_relabel_the_old_partial() {
    let h = Harness::start().await;
    let device = h.device(None);
    let local = h.path("rec.h5");
    // What an interrupted download of an older version left behind.
    std::fs::write(h.path("rec.h5.partial"), b"01234567").unwrap();
    std::fs::write(
        h.path("rec.h5.partial.json"),
        r#"{"modified":1700,"size":10}"#,
    )
    .unwrap();

    // The device refuses (the file is gone) before any byte arrives.
    let newer = DownloadOptions {
        stamp: Some(Stamp {
            size: 24,
            modified: 1800,
        }),
        ..Default::default()
    };
    device
        .download_file("rec.h5", &local, newer)
        .await
        .unwrap_err();
    // Old bytes under the new stamp would be continued by the next call.
    assert!(!h.path("rec.h5.partial").exists());
}

#[tokio::test]
async fn partial_of_another_version_is_restarted() {
    let h = Harness::start().await;
    let device = h.device(None);
    h.fake
        .state()
        .files
        .insert("rec.h5".into(), b"0123456789".to_vec());
    let local = h.path("rec.h5");
    let leave_partial = |stamp_json: Option<&str>| {
        std::fs::write(h.path("rec.h5.partial"), b"XXXXXX").unwrap();
        match stamp_json {
            Some(json) => std::fs::write(h.path("rec.h5.partial.json"), json).unwrap(),
            None => drop(std::fs::remove_file(h.path("rec.h5.partial.json"))),
        }
        h.fake.state().reads.clear();
    };
    let offsets = || -> Vec<u64> { h.fake.state().reads.iter().map(|r| r.1).collect() };
    let stamp = Some(Stamp {
        size: 10,
        modified: 1700,
    });

    // The stamp beside the partial names an older version of the file.
    leave_partial(Some(r#"{"size": 10, "modified": 1600}"#));
    let options = DownloadOptions {
        stamp,
        ..Default::default()
    };
    device
        .download_file("rec.h5", &local, options)
        .await
        .unwrap();
    assert_eq!(offsets(), [0]);
    assert_eq!(std::fs::read(&local).unwrap(), b"0123456789");

    // No stamp beside the partial, or an unreadable one: unidentified.
    for stamp_json in [None, Some("not json")] {
        leave_partial(stamp_json);
        let options = DownloadOptions {
            stamp,
            ..Default::default()
        };
        device
            .download_file("rec.h5", &local, options)
            .await
            .unwrap();
        assert_eq!(offsets(), [0]);
    }

    // A matching stamp, written by another client: continued.
    leave_partial(Some(r#"{"size": 10, "modified": 1700}"#));
    let options = DownloadOptions {
        stamp,
        ..Default::default()
    };
    device
        .download_file("rec.h5", &local, options)
        .await
        .unwrap();
    assert_eq!(offsets(), [6]);
    assert_eq!(std::fs::read(&local).unwrap(), b"XXXXXX6789");

    // resume: false ignores even a matching partial.
    leave_partial(Some(r#"{"size": 10, "modified": 1700}"#));
    let options = DownloadOptions {
        stamp,
        resume: false,
        progress: None,
    };
    device
        .download_file("rec.h5", &local, options)
        .await
        .unwrap();
    assert_eq!(offsets(), [0]);
    assert_eq!(std::fs::read(&local).unwrap(), b"0123456789");

    // Without a stamp the partial is trusted...
    leave_partial(None);
    device
        .download_file("rec.h5", &local, Default::default())
        .await
        .unwrap();
    assert_eq!(offsets(), [6]);

    // ...unless the device's file is now shorter than it: OUT_OF_RANGE, and
    // the download starts over.
    h.fake
        .state()
        .files
        .insert("rec.h5".into(), b"abc".to_vec());
    leave_partial(None);
    assert_eq!(
        device
            .download_file("rec.h5", &local, Default::default())
            .await
            .unwrap(),
        3
    );
    assert_eq!(offsets(), [6, 0]);
    assert_eq!(std::fs::read(&local).unwrap(), b"abc");
}

#[tokio::test]
async fn deploy_sends_metadata_then_the_package() {
    let h = Harness::start().await;
    let device = h.device(None);
    let package = h.path("synapse-example-app_0.1.0_arm64.deb");
    let data = vec![7u8; synapse::CHUNK_BYTES + 10];
    std::fs::write(&package, &data).unwrap();
    let answer = |status: StatusCode, message: &str| api::AppDeployResponse {
        status: status as i32,
        message: message.into(),
    };
    h.fake.state().deploy_answers = vec![
        answer(StatusCode::KOk, "installing"),
        answer(StatusCode::KOk, "done"),
    ];

    let mut events = Vec::new();
    device
        .deploy(&package, |event| events.push(event))
        .await
        .unwrap();

    let total = data.len() as u64;
    let deployed = std::mem::take(&mut h.fake.state().deployed);
    assert_eq!(deployed.len(), 3);
    match &deployed[0].data {
        Some(app_package_chunk::Data::Metadata(metadata)) => {
            assert_eq!(metadata.name, "synapse-example-app_0.1.0_arm64.deb");
            assert_eq!(metadata.version, "0.1.0");
            assert_eq!(metadata.size, total);
            // sha256 of 1 MiB + 10 bytes of 0x07, computed independently.
            assert_eq!(metadata.sha256_sum, SHA256_OF_PACKAGE);
        }
        other => panic!("expected metadata first, got {other:?}"),
    }
    let sizes: Vec<usize> = deployed[1..]
        .iter()
        .map(|chunk| match &chunk.data {
            Some(app_package_chunk::Data::FileChunk(bytes)) => bytes.len(),
            other => panic!("expected a file chunk, got {other:?}"),
        })
        .collect();
    assert_eq!(sizes, [synapse::CHUNK_BYTES, 10]);
    assert_eq!(
        events,
        [
            DeployEvent::Progress {
                sent: synapse::CHUNK_BYTES as u64,
                total
            },
            DeployEvent::Progress { sent: total, total },
            DeployEvent::Status("installing".into()),
            DeployEvent::Status("done".into()),
        ]
    );

    h.fake.state().deploy_answers = vec![
        answer(StatusCode::KOk, "installing"),
        answer(StatusCode::KInternalError, "dpkg failed"),
    ];
    match device.deploy(&package, |_| {}).await {
        Err(Error::Device { code, message }) => {
            assert_eq!(code, StatusCode::KInternalError);
            assert_eq!(message, "dpkg failed");
        }
        other => panic!("expected a device error, got {other:?}"),
    }
}

const SHA256_OF_PACKAGE: &str = "4d36211cd62d1076faf37752b7da54a2f375b77924adad560cc0b1becc00008c";

#[tokio::test]
async fn remaining_wrappers_reach_the_device() {
    let h = Harness::start().await;
    let device = h.device(Some("t"));
    h.fake.state().files.insert("a".into(), b"abc".to_vec());

    h.fake.state().taps = vec![tap(
        "broadband_source_1",
        "tcp://0.0.0.0:5555",
        api::TapType::Producer,
    )];
    let taps = device.list_taps().await.unwrap();
    assert_eq!(taps[0].name, "broadband_source_1");

    let files = device.list_files("", true).await.unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(
        Stamp::from(&files[0]),
        Stamp {
            size: 3,
            modified: 1700
        }
    );

    device.delete_file("a", false).await.unwrap();
    assert!(matches!(
        device.delete_file("a", false).await,
        Err(Error::Device { .. })
    ));

    let mut answers = device.stream_query(Default::default()).await.unwrap();
    let mut timestamps = Vec::new();
    while let Some(answer) = answers.next().await {
        timestamps.push(answer.unwrap().timestamp_ns);
    }
    assert_eq!(timestamps, [1, 2]);

    let mut logs = device.tail_logs(api::LogLevel::Info).await.unwrap();
    assert_eq!(logs.message().await.unwrap().unwrap().message, "hello");
    assert!(device
        .get_logs(Default::default())
        .await
        .unwrap()
        .is_empty());

    let settings = api::DeviceSettings {
        values: Some(Default::default()),
    };
    assert_eq!(
        device
            .update_device_settings(settings.clone())
            .await
            .unwrap(),
        settings
    );

    device.revoke_auth().await.unwrap();
    device.start().await.unwrap();
    assert_eq!(h.fake.auth_of("RevokeAuth"), [bearer("t")]);
    assert_eq!(h.fake.auth_of("Start"), [None]);
}

#[tokio::test]
async fn timeout_limits_single_answer_calls() {
    // A listener that accepts and then says nothing.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    let options = DeviceOptions {
        timeout: Some(std::time::Duration::from_millis(200)),
        ..Default::default()
    };
    let device = Device::new(&uri, options).unwrap();
    let started = std::time::Instant::now();
    let error = device.info().await.unwrap_err();
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
    assert!(matches!(error, Error::Rpc(_)), "{error:?}");
}

#[cfg(feature = "tap")]
mod taps {
    use super::*;
    use std::time::Duration;
    use synapse::Tap;
    use zeromq::{Socket, SocketRecv, SocketSend};

    /// The device advertises the address it bound, often every interface; the
    /// client is expected to keep only the port.
    fn advertised(endpoint: &zeromq::Endpoint) -> String {
        let port = endpoint.to_string().rsplit_once(':').unwrap().1.to_owned();
        format!("tcp://0.0.0.0:{port}")
    }

    #[tokio::test]
    async fn reads_from_a_producer_tap() {
        let h = Harness::start().await;
        let mut publisher = zeromq::PubSocket::new();
        let endpoint = publisher.bind("tcp://127.0.0.1:0").await.unwrap();
        h.fake.state().taps = vec![tap("out", &advertised(&endpoint), api::TapType::Producer)];
        let device = h.device(None);

        assert!(matches!(
            Tap::connect(&device, "nope").await,
            Err(Error::Tap(_))
        ));
        let mut tap = Tap::connect(&device, "out").await.unwrap();
        assert_eq!(tap.name(), "out");
        assert_eq!(tap.message_type(), "synapse.BroadbandFrame");
        assert!(matches!(tap.send(vec![1]).await, Err(Error::Tap(_))));

        // Nothing published yet.
        assert_eq!(tap.read(Duration::from_millis(50)).await.unwrap(), None);

        // A subscription takes a moment to reach the publisher, and what is
        // published before then is dropped, so publish until one arrives.
        let publishing = tokio::spawn(async move {
            loop {
                let _ = publisher.send(zeromq::ZmqMessage::from("frame")).await;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
        let message = tap.read(Duration::from_secs(5)).await.unwrap();
        publishing.abort();
        assert_eq!(message.as_deref(), Some(&b"frame"[..]));
    }

    #[tokio::test]
    async fn sends_to_a_consumer_tap() {
        let h = Harness::start().await;
        let mut subscriber = zeromq::SubSocket::new();
        let endpoint = subscriber.bind("tcp://127.0.0.1:0").await.unwrap();
        subscriber.subscribe("").await.unwrap();
        h.fake.state().taps = vec![tap("in", &advertised(&endpoint), api::TapType::Consumer)];
        let device = h.device(None);

        let mut tap = Tap::connect(&device, "in").await.unwrap();
        assert!(matches!(
            tap.read(Duration::from_millis(10)).await,
            Err(Error::Tap(_))
        ));

        let receiving = tokio::spawn(async move { subscriber.recv().await.unwrap() });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !receiving.is_finished() {
            assert!(tokio::time::Instant::now() < deadline, "nothing arrived");
            tap.send(vec![1, 2, 3]).await.unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let message = receiving.await.unwrap();
        assert_eq!(message.get(0).unwrap().as_ref(), [1, 2, 3]);
    }
}
