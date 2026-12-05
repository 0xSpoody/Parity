use std::{
    fs::File,
    io::{self, Read, Write},
    path::Path,
};

use chrono::{DateTime, Utc};
use reqwest::{Client, StatusCode, header};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

use super::Claim;

pub(super) struct Received {
    pub temporary: Option<NamedTempFile>,
    pub digest: [u8; 32],
    pub size: i64,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
}

#[derive(Debug)]
pub(super) struct Failure {
    pub code: &'static str,
    pub retry_after: i64,
}

impl From<&'static str> for Failure {
    fn from(code: &'static str) -> Self {
        Self {
            code,
            retry_after: 0,
        }
    }
}

pub(super) async fn receive(
    http: &Client,
    claim: &Claim,
    directory: &Path,
) -> Result<Received, Failure> {
    if claim.input_kind == "file" {
        let path = claim.location.clone();
        let directory = directory.to_owned();
        let maximum = claim.maximum_bytes;
        return tokio::task::spawn_blocking(move || {
            copy_file(Path::new(&path), maximum, &directory)
        })
        .await
        .map_err(|_| "input-file-copy-stopped")?;
    }

    let mut conditional = claim.etag.is_some() || claim.last_modified.is_some();
    loop {
        let mut request = http
            .get(&claim.location)
            .header(header::ACCEPT_ENCODING, "identity");
        if conditional {
            if let Some(etag) = &claim.etag {
                request = request.header(header::IF_NONE_MATCH, etag);
            }
            if let Some(modified) = &claim.last_modified {
                request = request.header(header::IF_MODIFIED_SINCE, modified);
            }
        }
        let mut response = request.send().await.map_err(|_| "http-unavailable")?;
        match response.status() {
            StatusCode::NOT_MODIFIED if conditional => {
                if let Some((digest, size)) = claim.previous()
                    && verify(&directory.join(hex::encode(digest)), &digest, size)
                {
                    return Ok(Received {
                        temporary: None,
                        digest,
                        size,
                        etag: claim.etag.clone(),
                        last_modified: claim.last_modified.clone(),
                    });
                }
                // A missing or damaged cache cannot confirm the provider's response.
                conditional = false;
            }
            StatusCode::OK => {
                let etag = validator(response.headers().get(header::ETAG));
                let last_modified = validator(response.headers().get(header::LAST_MODIFIED));
                if claim.input_kind == "https"
                    && !content_type_ok(
                        &claim.location,
                        response.headers().get(header::CONTENT_TYPE),
                    )
                {
                    return Err("unexpected-content-type".into());
                }
                if response
                    .headers()
                    .get_all(header::CONTENT_ENCODING)
                    .iter()
                    .any(|encoding| !encoding.as_bytes().eq_ignore_ascii_case(b"identity"))
                {
                    return Err("unexpected-content-encoding".into());
                }
                if response
                    .content_length()
                    .is_some_and(|n| n > claim.maximum_bytes as u64)
                {
                    return Err("body-too-large".into());
                }
                let mut capture = Capture::new(directory)?;
                while let Some(bytes) = response
                    .chunk()
                    .await
                    .map_err(|_| "http-body-interrupted")?
                {
                    capture.append(&bytes, claim.maximum_bytes)?;
                }
                if claim.input_kind == "https" && !capture.matches_payload(&claim.location) {
                    return Err("unexpected-content-payload".into());
                }
                return capture.finish(etag, last_modified);
            }
            status => {
                let mut failure = Failure::from(match status {
                    StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => "provider-access-denied",
                    StatusCode::TOO_MANY_REQUESTS => "provider-rate-limited",
                    StatusCode::NOT_MODIFIED => "unexpected-not-modified",
                    s if s.is_redirection() => "redirect-refused",
                    s if s.is_server_error() => "provider-server-error",
                    _ => "unexpected-http-status",
                });
                failure.retry_after = retry_after(response.headers().get(header::RETRY_AFTER));
                return Err(failure);
            }
        }
    }
}

fn content_type_ok(location: &str, value: Option<&header::HeaderValue>) -> bool {
    let Some(media_type) = value
        .and_then(|v| v.to_str().ok())
        .map(|v| v.split(';').next().unwrap_or_default().trim())
    else {
        return false;
    };
    let accepted = if location.ends_with(".gz") {
        [
            "application/gzip",
            "application/x-gzip",
            "application/octet-stream",
        ]
    } else {
        ["text/plain", "text/csv", "application/octet-stream"]
    };
    accepted
        .iter()
        .any(|expected| media_type.eq_ignore_ascii_case(expected))
}

fn validator(value: Option<&header::HeaderValue>) -> Option<String> {
    let text = value?.to_str().ok()?;
    (!text.is_empty() && text.len() <= 1024).then(|| text.to_owned())
}

fn retry_after(value: Option<&header::HeaderValue>) -> i64 {
    let Some(text) = value.and_then(|v| v.to_str().ok()) else {
        return 0;
    };
    text.parse::<i64>()
        .ok()
        .or_else(|| {
            DateTime::parse_from_rfc2822(text)
                .ok()
                .map(|t| t.timestamp() - Utc::now().timestamp())
        })
        .unwrap_or(0)
        .clamp(0, 604_800)
}

fn copy_file(path: &Path, maximum: i64, directory: &Path) -> Result<Received, Failure> {
    let mut source = File::open(path).map_err(|_| "input-file-unavailable")?;
    let metadata = source.metadata().map_err(|_| "input-file-unavailable")?;
    if !metadata.is_file() {
        return Err("input-not-a-file".into());
    }
    if metadata.len() > maximum as u64 {
        return Err("body-too-large".into());
    }
    let mut capture = Capture::new(directory)?;
    let mut buffer = [0; 32 * 1024];
    loop {
        let read = source
            .read(&mut buffer)
            .map_err(|_| "input-file-interrupted")?;
        if read == 0 {
            break;
        }
        capture.append(&buffer[..read], maximum)?;
    }
    let after = source.metadata().map_err(|_| "input-file-interrupted")?;
    if capture.size as u64 != metadata.len()
        || metadata.len() != after.len()
        || metadata.modified().ok() != after.modified().ok()
    {
        return Err("input-file-changed".into());
    }
    capture.finish(None, None)
}

struct Capture {
    file: NamedTempFile,
    hasher: Sha256,
    size: i64,
    prefix: [u8; 64],
}

impl Capture {
    fn new(directory: &Path) -> Result<Self, Failure> {
        Ok(Self {
            file: NamedTempFile::new_in(directory).map_err(|_| "archive-unavailable")?,
            hasher: Sha256::new(),
            size: 0,
            prefix: [0; 64],
        })
    }

    fn append(&mut self, bytes: &[u8], maximum: i64) -> Result<(), Failure> {
        if bytes.len() as i64 > maximum - self.size {
            return Err("body-too-large".into());
        }
        self.file
            .write_all(bytes)
            .map_err(|_| "archive-write-failed")?;
        let start = (self.size as usize).min(self.prefix.len());
        let count = (self.prefix.len() - start).min(bytes.len());
        self.prefix[start..start + count].copy_from_slice(&bytes[..count]);
        self.hasher.update(bytes);
        self.size += bytes.len() as i64;
        Ok(())
    }

    fn matches_payload(&self, location: &str) -> bool {
        if location.ends_with(".gz") {
            return self.prefix.starts_with(&[0x1f, 0x8b, 8]);
        }
        let data = &self.prefix[..(self.size as usize).min(self.prefix.len())];
        let data = data.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(data);
        data.iter()
            .copied()
            .find(|b| !b.is_ascii_whitespace())
            .is_some_and(|first| first != b'<' && first != 0)
    }

    fn finish(
        self,
        etag: Option<String>,
        last_modified: Option<String>,
    ) -> Result<Received, Failure> {
        if self.size == 0 {
            return Err("empty-body".into());
        }
        self.file
            .as_file()
            .sync_all()
            .map_err(|_| "archive-sync-failed")?;
        Ok(Received {
            temporary: Some(self.file),
            digest: self.hasher.finalize().into(),
            size: self.size,
            etag,
            last_modified,
        })
    }
}

pub(super) fn verify(path: &Path, digest: &[u8; 32], size: i64) -> bool {
    let Ok(file) = File::open(path) else {
        return false;
    };
    let mut hasher = Sha256::new();
    io::copy(&mut file.take(size as u64 + 1), &mut hasher)
        .is_ok_and(|n| n as i64 == size && &<[u8; 32]>::from(hasher.finalize()) == digest)
}

pub(super) fn persist(download: &mut Received, directory: &Path) -> Result<(), Failure> {
    let target = directory.join(hex::encode(download.digest));
    if let Some(file) = download.temporary.take() {
        match file.persist_noclobber(&target) {
            Ok(_) => {}
            Err(error) if error.error.kind() == io::ErrorKind::AlreadyExists => {
                if !verify(&target, &download.digest, download.size) {
                    return Err("archive-digest-conflict".into());
                }
            }
            Err(_) => return Err("archive-commit-failed".into()),
        }
    }
    Ok(())
}
