use std::{
    fs::File,
    io::{self, BufRead, BufReader, Read, Write},
    path::Path,
};

use anyhow::{Context, Result};
use flate2::bufread::MultiGzDecoder;
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

use crate::input::Artifact;

const RAW_LIMIT: u64 = 128 * 1024 * 1024;
const DECODED_LIMIT: u64 = 256 * 1024 * 1024;

struct HashRead {
    raw: File,
    hash: Sha256,
    remaining: u64,
    archive: Option<NamedTempFile>,
}

fn bounded_read(
    input: &mut impl Read,
    buffer: &mut [u8],
    remaining: &mut u64,
) -> io::Result<usize> {
    if buffer.is_empty() {
        return Ok(0);
    }
    let limit = buffer.len().min((*remaining + 1) as usize);
    let count = input.read(&mut buffer[..limit])?;
    *remaining = remaining
        .checked_sub(count as u64)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "input exceeds byte limit"))?;
    Ok(count)
}

impl Read for HashRead {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let count = bounded_read(&mut self.raw, buffer, &mut self.remaining)?;
        self.hash.update(&buffer[..count]);
        if let Some(archive) = &mut self.archive {
            archive.write_all(&buffer[..count])?;
        }
        Ok(count)
    }
}

enum Encoding {
    Plain(BufReader<HashRead>),
    Gzip(Box<MultiGzDecoder<BufReader<HashRead>>>),
}

pub(crate) struct Input {
    encoding: Encoding,
    remaining: u64,
}

impl Input {
    pub(crate) fn open(path: &Path, archive: Option<&Path>) -> Result<Self> {
        let mut raw = BufReader::with_capacity(
            64 * 1024,
            HashRead {
                raw: File::open(path).with_context(|| format!("open {}", path.display()))?,
                hash: Sha256::new(),
                remaining: RAW_LIMIT,
                archive: archive.map(NamedTempFile::new_in).transpose()?,
            },
        );
        let encoding = if raw.fill_buf()?.starts_with(&[0x1f, 0x8b]) {
            Encoding::Gzip(Box::new(MultiGzDecoder::new(raw)))
        } else {
            Encoding::Plain(raw)
        };
        Ok(Self {
            encoding,
            remaining: DECODED_LIMIT,
        })
    }

    // Call after reading decoded EOF, including gzip footer validation.
    pub(crate) fn artifact(self) -> Artifact {
        let raw = match self.encoding {
            Encoding::Plain(reader) => reader.into_inner(),
            Encoding::Gzip(reader) => reader.into_inner().into_inner(),
        };
        Artifact {
            sha256: raw.hash.finalize().into(),
            bytes: (RAW_LIMIT - raw.remaining) as i64,
            archive: raw.archive,
        }
    }
}

impl Read for Input {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        match &mut self.encoding {
            Encoding::Plain(reader) => bounded_read(reader, buffer, &mut self.remaining),
            Encoding::Gzip(reader) => bounded_read(reader, buffer, &mut self.remaining),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_bound_requires_eof_at_limit() {
        let mut buffer = [0; 8];
        assert_eq!(
            bounded_read(&mut &b"x"[..], &mut buffer, &mut 1).unwrap(),
            1
        );
        assert_eq!(bounded_read(&mut &b""[..], &mut buffer, &mut 0).unwrap(), 0);
        assert!(bounded_read(&mut &b"xx"[..], &mut buffer, &mut 1).is_err());
    }
}
