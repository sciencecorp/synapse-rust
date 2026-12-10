use std::io::SeekFrom;
use std::path::{Path, PathBuf};

use tokio::fs;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::codec::Streaming;

use crate::api::{self, list_files_response::File};
use crate::{Device, Result};

/// Size of the pieces a file is uploaded in. Well under gRPC's 4 MB message
/// limit.
pub const CHUNK_BYTES: usize = 1 << 20;

const PARTIAL_SUFFIX: &str = ".partial";
/// Beside each `.partial`: which version of the device's file it holds, as
/// `{"size": ..., "modified": ...}`. The format the other Synapse clients
/// write, so a download one of them started can be finished by another.
const STAMP_SUFFIX: &str = ".partial.json";

/// Identifies one version of a file on the device: its size and modification
/// time, as [`Device::list_files`] reports them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stamp {
    pub size: u64,
    pub modified: u64,
}

impl From<&File> for Stamp {
    fn from(file: &File) -> Self {
        Stamp {
            size: file.size_bytes,
            modified: file.modified,
        }
    }
}

/// How [`Device::download_file`] treats an earlier, interrupted download.
pub struct DownloadOptions<'a> {
    /// The device file's stamp. With it, a partial download of an older
    /// version of the file is restarted instead of continued.
    pub stamp: Option<Stamp>,
    /// Continue a leftover partial download. `false` starts over.
    pub resume: bool,
    /// Hears the bytes written so far and the file's size.
    pub progress: Option<&'a mut (dyn FnMut(u64, u64) + Send)>,
}

impl Default for DownloadOptions<'_> {
    fn default() -> Self {
        Self {
            stamp: None,
            resume: true,
            progress: None,
        }
    }
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

async fn size_of(path: &Path) -> Option<u64> {
    fs::metadata(path).await.ok().map(|m| m.len())
}

/// Bytes already downloaded of this exact version of the file, else 0.
///
/// A partial is only worth continuing if the device's file is unchanged since
/// it was started; resuming onto a replaced file would splice two different
/// files together. Without a stamp to compare against, the partial is trusted.
async fn resume_offset(local: &Path, stamp: Option<Stamp>) -> u64 {
    let Some(have) = size_of(&with_suffix(local, PARTIAL_SUFFIX)).await else {
        return 0;
    };
    let Some(stamp) = stamp else {
        return have;
    };
    let saved = fs::read(with_suffix(local, STAMP_SUFFIX))
        .await
        .ok()
        .and_then(|raw| serde_json::from_slice::<serde_json::Value>(&raw).ok());
    let field = |name: &str| saved.as_ref()?.get(name)?.as_u64();
    if field("size") == Some(stamp.size) && field("modified") == Some(stamp.modified) {
        have
    } else {
        0 // stale or unidentified: start over
    }
}

async fn discard_partial(local: &Path) {
    for suffix in [PARTIAL_SUFFIX, STAMP_SUFFIX] {
        let _ = fs::remove_file(with_suffix(local, suffix)).await;
    }
}

/// Files travel over the same connection, and under the same pairing token,
/// as every other call. Paths are relative to the device's data root and
/// cannot leave it.
impl Device {
    /// Lists a directory on the device. An empty `path` is the data root.
    pub async fn list_files(&self, path: &str, recursive: bool) -> Result<Vec<File>> {
        let request = self.unary_request(api::ListFilesRequest {
            path: path.to_owned(),
            recursive,
        });
        Ok(self.rpc().list_files(request).await?.into_inner().files)
    }

    /// Streams a file off the device, from `start_offset_bytes` on.
    /// [`download_file`](Self::download_file) saves it to disk.
    pub async fn read_file(
        &self,
        path: &str,
        start_offset_bytes: u64,
    ) -> Result<Streaming<api::ReadFileResponse>> {
        let request = api::ReadFileRequest {
            path: path.to_owned(),
            start_offset_bytes,
        };
        Ok(self.rpc().read_file(request).await?.into_inner())
    }

    /// Downloads `remote` to `local` and returns the file's size in bytes.
    ///
    /// Bytes land in `<local>.partial`, which is renamed over `local` only
    /// once the download is complete. So `local` is never half-written, and
    /// resuming is unambiguous: only a leftover `.partial` is continued, never
    /// a complete file that happens to share the name.
    pub async fn download_file(
        &self,
        remote: &str,
        local: impl AsRef<Path>,
        mut options: DownloadOptions<'_>,
    ) -> Result<u64> {
        let local = local.as_ref();
        let partial = with_suffix(local, PARTIAL_SUFFIX);
        let stamp_path = with_suffix(local, STAMP_SUFFIX);

        let start = if options.resume {
            resume_offset(local, options.stamp).await
        } else {
            0
        };
        if let Some(dir) = local.parent().filter(|d| !d.as_os_str().is_empty()) {
            fs::create_dir_all(dir).await?;
        }
        if start == 0 {
            // Before the new stamp is written: a partial of another version
            // must never be left carrying this version's stamp, or a later
            // call would continue it. The device can refuse the download
            // before this file is ever reopened and emptied.
            match fs::remove_file(&partial).await {
                Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                    return Err(error.into())
                }
                _ => {}
            }
        }
        match options.stamp {
            Some(stamp) => {
                let json = serde_json::json!({"size": stamp.size, "modified": stamp.modified});
                fs::write(&stamp_path, json.to_string()).await?;
            }
            // A stamp left here would describe another download.
            None => {
                let _ = fs::remove_file(&stamp_path).await;
            }
        }

        let mut result = self
            .fetch(remote, &partial, start, &mut options.progress)
            .await;
        if let Err(error) = &result {
            // The device's copy is now shorter than what we had: it changed
            // since the interrupted download, so that partial is of another
            // file.
            if start != 0 && error.rpc_code() == Some(tonic::Code::OutOfRange) {
                result = self.fetch(remote, &partial, 0, &mut options.progress).await;
            }
        }
        let written = match result {
            Ok(written) => written,
            Err(error) => {
                // The partial is created before the first chunk arrives, and
                // the device's errors, such as "no such file", only arrive
                // after. Nothing received means nothing to resume.
                if size_of(&partial).await.unwrap_or(0) == 0 {
                    discard_partial(local).await;
                }
                return Err(error);
            }
        };

        fs::rename(&partial, local).await?;
        discard_partial(local).await; // just the stamp, now
        Ok(written)
    }

    async fn fetch(
        &self,
        remote: &str,
        partial: &Path,
        start: u64,
        progress: &mut Option<&mut (dyn FnMut(u64, u64) + Send)>,
    ) -> Result<u64> {
        let mut chunks = self.read_file(remote, start).await?;
        // Opened before the first chunk: the device sends none for an empty
        // file, and that file still has to exist afterwards.
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(start == 0)
            .open(partial)
            .await?;
        file.set_len(start).await?;
        file.seek(SeekFrom::Start(start)).await?;

        let mut written = start;
        let mut outcome = Ok(());
        loop {
            match chunks.message().await {
                Ok(Some(chunk)) => {
                    file.write_all(&chunk.data).await?;
                    written += chunk.data.len() as u64;
                    if let Some(progress) = progress {
                        progress(written, chunk.file_size_bytes);
                    }
                }
                Ok(None) => break,
                Err(status) => {
                    outcome = Err(status.into());
                    break;
                }
            }
        }
        // What did arrive is kept on disk either way, for the next attempt.
        file.flush().await?;
        file.sync_all().await?;
        outcome.map(|()| written)
    }

    /// Writes a file on the device from chunks of bytes, replacing any file
    /// already at `remote`. [`upload_file`](Self::upload_file) sends a local
    /// file.
    ///
    /// Each chunk travels as one message and must stay under gRPC's 4 MB
    /// limit; see [`CHUNK_BYTES`].
    pub async fn write_file<S>(&self, remote: &str, chunks: S) -> Result<api::WriteFileResponse>
    where
        S: tokio_stream::Stream<Item = Vec<u8>> + Send + 'static,
    {
        use tokio_stream::StreamExt;
        // The first message carries the path and no data, so the device can
        // open the target before any bytes arrive.
        let first = api::WriteFileRequest {
            path: remote.to_owned(),
            data: Vec::new(),
        };
        let rest = chunks.map(|data| api::WriteFileRequest {
            path: String::new(),
            data,
        });
        let messages = tokio_stream::once(first).chain(rest);
        Ok(self.rpc().write_file(messages).await?.into_inner())
    }

    /// Uploads `local` to `remote` and returns the bytes the device wrote.
    /// `progress` hears the bytes sent so far and the file's size.
    pub async fn upload_file(
        &self,
        local: impl AsRef<Path>,
        remote: &str,
        mut progress: impl FnMut(u64, u64) + Send,
    ) -> Result<u64> {
        let mut file = fs::File::open(local.as_ref()).await?;
        let total = file.metadata().await?.len();

        let (tx, rx) = mpsc::channel(4);
        let sender = async move {
            let mut buf = vec![0u8; CHUNK_BYTES];
            let mut sent = 0u64;
            loop {
                let n = file.read(&mut buf).await?;
                if n == 0 {
                    return Ok::<(), std::io::Error>(());
                }
                if tx.send(buf[..n].to_vec()).await.is_err() {
                    // The call ended early; its own result says why.
                    return Ok(());
                }
                sent += n as u64;
                progress(sent, total);
            }
        };
        let call = self.write_file(remote, ReceiverStream::new(rx));
        tokio::pin!(sender, call);

        // A failed read returns from here, which drops and so cancels the
        // call. Ending the stream instead would look like the end of the
        // file, and the device would keep a truncated copy.
        let mut sending = true;
        loop {
            tokio::select! {
                response = &mut call => return Ok(response?.bytes_written),
                result = &mut sender, if sending => { result?; sending = false; }
            }
        }
    }

    /// Deletes a file, or with `recursive` a directory and everything in it.
    pub async fn delete_file(&self, path: &str, recursive: bool) -> Result<()> {
        let request = self.unary_request(api::DeleteFileRequest {
            path: path.to_owned(),
            recursive,
        });
        let response = self.rpc().delete_file(request).await?.into_inner();
        match response.status_code() {
            api::StatusCode::KOk => Ok(()),
            code => Err(crate::Error::Device {
                code,
                message: format!("could not delete {path}"),
            }),
        }
    }
}
