//! Pairing tokens.
//!
//! A device that requires pairing refuses most calls until the client sends a
//! token. Tokens are stored per device serial in a user-wide file, by default
//! `$HOME/.scifi-env` (override with the `SCIFI_ENV_FILE` environment
//! variable). The file is shared with `synapsectl` and the other Synapse
//! clients, so a device paired with one is paired with all of them:
//!
//! ```text
//! # serial            name           token
//! NYX1512-0042        sci-fi-1234    f3a9c1...
//! ```
//!
//! Entries are keyed on the serial because device names are neither unique
//! nor stable. The name is a human-readable hint only.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use http::header::AUTHORIZATION;
use http::HeaderValue;
use tonic::body::Body;
use tonic::transport::Channel;
use tower_service::Service;

use crate::api::synapse_device_client::SynapseDeviceClient;

const HEADER: &str = "# serial\tname\ttoken\n";

/// Calls the device accepts without a token. Mirrors scifi-server's open set;
/// every other call is refused without one.
pub const OPEN_METHODS: [&str; 2] = [
    "/synapse.SynapseDevice/Info",
    "/synapse.SynapseDevice/RequestAuth",
];

/// How long the lookup of a device's serial may take before a call goes out
/// without a token.
const SERIAL_LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);

/// Makes each save and remove in this process one step, so two of them cannot
/// both start from the same file and lose each other's change. Other
/// processes (`synapsectl` among them) are not held off: the file has no lock.
static STORE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// The time limit a call carries in its `grpc-timeout` header, if it has one.
fn call_timeout(headers: &http::HeaderMap) -> Option<Duration> {
    let value = headers.get("grpc-timeout")?.to_str().ok()?;
    let (amount, unit) = value.split_at(value.len().checked_sub(1)?);
    let amount: u64 = amount.parse().ok()?;
    Some(match unit {
        "H" => Duration::from_secs(amount.saturating_mul(3600)),
        "M" => Duration::from_secs(amount.saturating_mul(60)),
        "S" => Duration::from_secs(amount),
        "m" => Duration::from_millis(amount),
        "u" => Duration::from_micros(amount),
        "n" => Duration::from_nanos(amount),
        _ => return None,
    })
}

/// One stored pairing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TokenEntry {
    /// The device's name when it was paired. A hint for people, not a key.
    pub name: String,
    /// The pairing token.
    pub token: String,
}

/// The token file: `SCIFI_ENV_FILE` if set, else `.scifi-env` in the home
/// directory.
pub fn env_file_path() -> PathBuf {
    if let Some(path) = std::env::var_os("SCIFI_ENV_FILE").filter(|p| !p.is_empty()) {
        return PathBuf::from(path);
    }
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_default();
    home.join(".scifi-env")
}

/// Every stored pairing, by serial, from the default file.
pub fn load_tokens() -> BTreeMap<String, TokenEntry> {
    load_tokens_from(&env_file_path())
}

/// The token stored for `serial` in the default file.
pub fn token_for_serial(serial: &str) -> Option<String> {
    token_for_serial_in(&env_file_path(), serial)
}

/// Adds or replaces the entry for `serial` in the default file.
pub fn save_token(serial: &str, name: &str, token: &str) -> io::Result<()> {
    save_token_to(&env_file_path(), serial, name, token)
}

/// Drops the entry for `serial` from the default file. `false` if there was
/// none.
pub fn remove_token(serial: &str) -> io::Result<bool> {
    remove_token_from(&env_file_path(), serial)
}

/// Like [`load_tokens`], from a file of the caller's choosing. A missing or
/// unreadable file is empty; malformed lines are skipped.
pub fn load_tokens_from(path: &Path) -> BTreeMap<String, TokenEntry> {
    let mut tokens = BTreeMap::new();
    let Ok(text) = std::fs::read_to_string(path) else {
        return tokens;
    };
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut fields = line.split_whitespace();
        if let (Some(serial), Some(name), Some(token)) =
            (fields.next(), fields.next(), fields.next())
        {
            tokens.insert(
                serial.to_owned(),
                TokenEntry {
                    name: name.to_owned(),
                    token: token.to_owned(),
                },
            );
        }
    }
    tokens
}

/// Like [`token_for_serial`], from a file of the caller's choosing.
pub fn token_for_serial_in(path: &Path, serial: &str) -> Option<String> {
    load_tokens_from(path).remove(serial).map(|e| e.token)
}

/// Like [`save_token`], to a file of the caller's choosing.
pub fn save_token_to(path: &Path, serial: &str, name: &str, token: &str) -> io::Result<()> {
    for (what, value) in [("serial", serial), ("token", token)] {
        // Fields are whitespace-separated, so one with a gap (or nothing in
        // it) would read back as a different entry.
        if value.is_empty() || value.contains(char::is_whitespace) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{what} must be non-empty and free of whitespace"),
            ));
        }
    }
    // The name is only a hint, so it is made to fit rather than refused.
    let name = name.split_whitespace().collect::<Vec<_>>().join("-");
    let name = if name.is_empty() { "-" } else { name.as_str() };
    let _held = STORE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut tokens = load_tokens_from(path);
    tokens.insert(
        serial.to_owned(),
        TokenEntry {
            name: name.to_owned(),
            token: token.to_owned(),
        },
    );
    write_tokens(path, &tokens)
}

/// Like [`remove_token`], from a file of the caller's choosing.
pub fn remove_token_from(path: &Path, serial: &str) -> io::Result<bool> {
    let _held = STORE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut tokens = load_tokens_from(path);
    if tokens.remove(serial).is_none() {
        return Ok(false);
    }
    write_tokens(path, &tokens)?;
    Ok(true)
}

fn write_tokens(path: &Path, tokens: &BTreeMap<String, TokenEntry>) -> io::Result<()> {
    let dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    std::fs::create_dir_all(dir)?;

    let mut text = String::from(HEADER);
    for (serial, entry) in tokens {
        text.push_str(&format!("{serial}\t{}\t{}\n", entry.name, entry.token));
    }

    // Written to a temporary file beside the target and renamed over it, so a
    // reader sees the whole old file or the whole new one, and a crash
    // mid-write cannot lose every device's token. The temporary file is
    // private from the moment it exists and synced before the rename.
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    let tmp = dir.join(format!(".scifi-env.{}.{nanos}.tmp", std::process::id()));
    let result = (|| {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&tmp)?;
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp, path)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result
}

enum TokenState {
    /// Nothing looked up yet; the first gated call does it.
    Unresolved,
    Resolved(Option<HeaderValue>),
}

struct Shared {
    token: tokio::sync::Mutex<TokenState>,
    token_file: PathBuf,
}

/// The connection to a device, with the pairing token attached to every call
/// that needs one.
///
/// Calls in [`OPEN_METHODS`] go out without a token. For any other call, a
/// token given explicitly is used as is. Without one the token is looked up
/// once, on the first such call: if the token file has entries, one `Info`
/// call learns the device's serial and the file is searched for it. An
/// unpaired user with no token file pays nothing.
#[derive(Clone)]
pub struct AuthChannel {
    inner: Channel,
    shared: Arc<Shared>,
}

fn bearer(token: &str) -> Option<HeaderValue> {
    let mut value = HeaderValue::from_str(&format!("Bearer {token}")).ok()?;
    value.set_sensitive(true);
    Some(value)
}

impl AuthChannel {
    pub(crate) fn new(inner: Channel, token: Option<&str>, token_file: PathBuf) -> Self {
        let state = match token {
            Some(token) => TokenState::Resolved(bearer(token)),
            None => TokenState::Unresolved,
        };
        Self {
            inner,
            shared: Arc::new(Shared {
                token: tokio::sync::Mutex::new(state),
                token_file,
            }),
        }
    }

    pub(crate) fn token_file(&self) -> &Path {
        &self.shared.token_file
    }

    /// Replaces the token sent from now on; `None` sends none.
    pub(crate) async fn set_token(&self, token: Option<&str>) {
        *self.shared.token.lock().await = TokenState::Resolved(token.and_then(bearer));
    }

    /// `limit` is the calling request's own time limit: the lookup happens
    /// before that request is sent, so it must not outlast it.
    async fn token(
        shared: &Shared,
        channel: Channel,
        limit: Option<Duration>,
    ) -> Option<HeaderValue> {
        let limit = limit.map_or(SERIAL_LOOKUP_TIMEOUT, |l| l.min(SERIAL_LOOKUP_TIMEOUT));
        let mut state = tokio::time::timeout(limit, shared.token.lock())
            .await
            .ok()?;
        if let TokenState::Resolved(token) = &*state {
            return token.clone();
        }
        // A lookup that could not reach the device is not remembered: the
        // device may only be unreachable for now, and the next call tries
        // again.
        let token = Self::lookup(&shared.token_file, channel, limit).await?;
        *state = TokenState::Resolved(token.clone());
        token
    }

    /// The stored token for the device on `channel`, if it has one. `None`
    /// when the device could not be asked for its serial.
    async fn lookup(
        token_file: &Path,
        channel: Channel,
        limit: Duration,
    ) -> Option<Option<HeaderValue>> {
        let tokens = load_tokens_from(token_file);
        if tokens.is_empty() {
            // Nothing paired anywhere: do not pay for an Info call.
            return Some(None);
        }
        let mut request = tonic::Request::new(());
        request.set_timeout(limit);
        let info = SynapseDeviceClient::new(channel).info(request).await.ok()?;
        let entry = tokens.get(&info.into_inner().serial);
        Some(entry.and_then(|entry| bearer(&entry.token)))
    }
}

impl Service<http::Request<Body>> for AuthChannel {
    type Response = <Channel as Service<http::Request<Body>>>::Response;
    type Error = <Channel as Service<http::Request<Body>>>::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: http::Request<Body>) -> Self::Future {
        // The clone that was polled ready is the one that must make the call.
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        let shared = self.shared.clone();
        Box::pin(async move {
            if !OPEN_METHODS.contains(&request.uri().path()) {
                let limit = call_timeout(request.headers());
                if let Some(token) = Self::token(&shared, inner.clone(), limit).await {
                    request.headers_mut().insert(AUTHORIZATION, token);
                }
            }
            inner.call(request).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn call_timeout_reads_the_grpc_header() {
        let mut headers = http::HeaderMap::new();
        assert_eq!(call_timeout(&headers), None);
        headers.insert("grpc-timeout", HeaderValue::from_static("200m"));
        assert_eq!(call_timeout(&headers), Some(Duration::from_millis(200)));
        headers.insert("grpc-timeout", HeaderValue::from_static("3S"));
        assert_eq!(call_timeout(&headers), Some(Duration::from_secs(3)));
        headers.insert("grpc-timeout", HeaderValue::from_static("soon"));
        assert_eq!(call_timeout(&headers), None);
    }

    #[test]
    fn missing_file_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        assert!(load_tokens_from(&dir.path().join("nope")).is_empty());
    }

    #[test]
    fn save_load_remove_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nested").join("scifi-env");

        save_token_to(&path, "NYX-0002", "sci-fi-2", "bbb").unwrap();
        save_token_to(&path, "NYX-0001", "sci-fi-1", "aaa").unwrap();
        save_token_to(&path, "NYX-0002", "renamed", "ccc").unwrap();

        // The format synapsectl reads and writes: header, then tab-separated
        // entries sorted by serial.
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "# serial\tname\ttoken\nNYX-0001\tsci-fi-1\taaa\nNYX-0002\trenamed\tccc\n"
        );
        assert_eq!(
            token_for_serial_in(&path, "NYX-0002").as_deref(),
            Some("ccc")
        );
        assert_eq!(token_for_serial_in(&path, "other"), None);

        assert!(remove_token_from(&path, "NYX-0002").unwrap());
        assert!(!remove_token_from(&path, "NYX-0002").unwrap());
        assert_eq!(load_tokens_from(&path).len(), 1);

        // No temporary file is left behind.
        let leftovers: Vec<_> = std::fs::read_dir(path.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(leftovers, ["scifi-env"]);
    }

    #[test]
    fn reads_what_other_clients_write() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("env");
        std::fs::write(
            &path,
            "# serial            name           token\n\
             \n\
             NYX1512-0042        sci-fi-1234    f3a9c1\n\
             malformed-line\n\
             \tNYX-7\tn\tt\textra\n",
        )
        .unwrap();
        let tokens = load_tokens_from(&path);
        assert_eq!(tokens.len(), 2);
        assert_eq!(tokens["NYX1512-0042"].name, "sci-fi-1234");
        assert_eq!(tokens["NYX1512-0042"].token, "f3a9c1");
        assert_eq!(tokens["NYX-7"].token, "t");
    }

    #[test]
    fn refuses_fields_that_would_not_read_back() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("env");
        assert!(save_token_to(&path, "two words", "n", "t").is_err());
        assert!(save_token_to(&path, "", "n", "t").is_err());
        assert!(save_token_to(&path, "S", "n", "a\nb").is_err());
        assert!(!path.exists());

        // A name is a hint, so it is adjusted instead.
        save_token_to(&path, "S1", "my  device", "t1").unwrap();
        save_token_to(&path, "S2", "", "t2").unwrap();
        let tokens = load_tokens_from(&path);
        assert_eq!(tokens["S1"].name, "my-device");
        assert_eq!(tokens["S1"].token, "t1");
        assert_eq!(tokens["S2"].token, "t2");
    }

    #[cfg(unix)]
    #[test]
    fn file_is_private() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("env");
        save_token_to(&path, "S", "n", "t").unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
}
