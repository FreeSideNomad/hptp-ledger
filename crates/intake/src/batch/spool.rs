//! The upload's step 2: the body read once, line by line, each line checked, the bytes hashed,
//! and the checked lines written to a local spool file as COPY rows. No database is touched.
use crate::batch::Limits;
use crate::batch::line;
use bytes::Bytes;
use futures::{Stream, StreamExt};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashSet};
use std::fmt::Display;
use std::path::{Path, PathBuf};
use tokio::io::{AsyncWriteExt, BufWriter};
use uuid::Uuid;

/// The most problems a `400` lists.
pub const MAX_PROBLEMS: usize = 100;

/// This process's spool directory (`BATCH_SPOOL_DIR/{instance}`).
pub struct Spooler {
    dir: PathBuf,
}

impl Spooler {
    /// Create `dir` if missing and remove whatever is in it: spools a crashed process left.
    pub fn open(dir: PathBuf) -> std::io::Result<Spooler> {
        std::fs::create_dir_all(&dir)?;
        for entry in std::fs::read_dir(&dir)? {
            let path = entry?.path();
            if path.is_dir() {
                std::fs::remove_dir_all(&path)?;
            } else {
                std::fs::remove_file(&path)?;
            }
        }
        Ok(Spooler { dir })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }
}

/// A spool file, removed when dropped.
#[derive(Debug)]
pub struct SpoolFile {
    path: PathBuf,
}

impl SpoolFile {
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for SpoolFile {
    fn drop(&mut self) {
        if let Err(e) = std::fs::remove_file(&self.path)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!("spool {}: {e}", self.path.display());
        }
    }
}

/// A file checked and spooled.
#[derive(Debug)]
pub struct Spooled {
    pub file: SpoolFile,
    pub lines: i64,
    pub sha256: [u8; 32],
    /// The partitions with lines, ascending.
    pub partitions: Vec<i16>,
}

/// Why an upload ended before its load.
#[derive(Debug)]
pub enum UploadError {
    /// `400`: the problems, each `line N: …`, at most [`MAX_PROBLEMS`].
    Invalid(Vec<String>),
    /// `413`.
    TooLarge(String),
    /// The client's body failed: it went away.
    Body(String),
    /// The spool could not be written.
    Io(std::io::Error),
}

impl From<std::io::Error> for UploadError {
    fn from(e: std::io::Error) -> Self {
        UploadError::Io(e)
    }
}

/// Splits a byte stream into lines, enforcing the size limits.
struct Lines {
    pending: Vec<u8>,
    bytes: u64,
    next: i64,
    limits: Limits,
}

impl Lines {
    fn new(limits: Limits) -> Lines {
        Lines {
            pending: Vec::new(),
            bytes: 0,
            next: 1,
            limits,
        }
    }

    /// Feed a chunk; `each` gets every complete line (number, bytes without `\n` or `\r\n`).
    fn feed(&mut self, chunk: &[u8], each: &mut impl FnMut(i64, &[u8])) -> Result<(), UploadError> {
        self.bytes += chunk.len() as u64;
        if self.bytes > self.limits.max_bytes {
            return Err(UploadError::TooLarge(format!(
                "the file is over {} bytes",
                self.limits.max_bytes
            )));
        }
        let mut rest = chunk;
        while let Some(i) = rest.iter().position(|b| *b == b'\n') {
            self.pending.extend_from_slice(&rest[..i]);
            rest = &rest[i + 1..];
            self.emit(each)?;
        }
        self.pending.extend_from_slice(rest);
        self.check_line_size()
    }

    /// The last line, if the file did not end with a newline.
    fn finish(&mut self, each: &mut impl FnMut(i64, &[u8])) -> Result<(), UploadError> {
        if !self.pending.is_empty() {
            self.emit(each)?;
        }
        Ok(())
    }

    fn check_line_size(&self) -> Result<(), UploadError> {
        if self.pending.len() > self.limits.max_line_bytes + 1 {
            return Err(UploadError::TooLarge(format!(
                "line {} is over {} bytes",
                self.next, self.limits.max_line_bytes
            )));
        }
        Ok(())
    }

    fn emit(&mut self, each: &mut impl FnMut(i64, &[u8])) -> Result<(), UploadError> {
        if self.pending.last() == Some(&b'\r') {
            self.pending.pop();
        }
        if self.pending.len() > self.limits.max_line_bytes {
            return Err(UploadError::TooLarge(format!(
                "line {} is over {} bytes",
                self.next, self.limits.max_line_bytes
            )));
        }
        if self.next as u64 > self.limits.max_lines {
            return Err(UploadError::TooLarge(format!(
                "the file is over {} lines",
                self.limits.max_lines
            )));
        }
        each(self.next, &self.pending);
        self.next += 1;
        self.pending.clear();
        Ok(())
    }
}

/// Check every line of `body`, hash it, and spool its rows for `batch_id`. Ends at the first
/// limit passed, at a body error, or at the end with [`UploadError::Invalid`] if any line had a
/// problem (reading stops once [`MAX_PROBLEMS`] are found). The spool is removed on every error.
pub async fn spool<S, E>(
    spooler: &Spooler,
    batch_id: Uuid,
    mut body: S,
    limits: &Limits,
) -> Result<Spooled, UploadError>
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: Display,
{
    let file = SpoolFile {
        path: spooler
            .dir
            .join(format!("{batch_id}-{}.copy", Uuid::now_v7())),
    };
    let mut out = BufWriter::with_capacity(256 * 1024, tokio::fs::File::create(file.path()).await?);
    let mut hasher = Sha256::new();
    let mut lines = Lines::new(*limits);
    let mut seen: HashSet<Uuid> = HashSet::new();
    let mut partitions: BTreeSet<i16> = BTreeSet::new();
    let mut problems: Vec<String> = Vec::new();
    let mut rows: Vec<String> = Vec::new();
    let mut take =
        |n: i64, raw: &[u8], problems: &mut Vec<String>, rows: &mut Vec<String>| match line::check(
            n, raw,
        ) {
            Ok(c) if !seen.insert(c.txn_id) => {
                problems.push(format!(
                    "line {n}: txn_id {} repeats an earlier line",
                    c.txn_id
                ));
            }
            Ok(c) => {
                if problems.is_empty() {
                    partitions.insert(c.partition);
                    rows.push(line::copy_row(batch_id, &c));
                }
            }
            Err(p) => problems.push(format!("line {n}: {p}")),
        };
    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(|e| UploadError::Body(e.to_string()))?;
        hasher.update(&chunk);
        lines.feed(&chunk, &mut |n, raw| take(n, raw, &mut problems, &mut rows))?;
        for r in rows.drain(..) {
            out.write_all(r.as_bytes()).await?;
        }
        if problems.len() >= MAX_PROBLEMS {
            problems.truncate(MAX_PROBLEMS);
            return Err(UploadError::Invalid(problems));
        }
    }
    lines.finish(&mut |n, raw| take(n, raw, &mut problems, &mut rows))?;
    for r in rows.drain(..) {
        out.write_all(r.as_bytes()).await?;
    }
    let count = lines.next - 1;
    if count == 0 && problems.is_empty() {
        return Err(UploadError::Invalid(vec!["the file is empty".into()]));
    }
    if !problems.is_empty() {
        problems.truncate(MAX_PROBLEMS);
        return Err(UploadError::Invalid(problems));
    }
    out.flush().await?;
    Ok(Spooled {
        file,
        lines: count,
        sha256: hasher.finalize().into(),
        partitions: partitions.into_iter().collect(),
    })
}

/// Step 1's read of a body whose `batch_id` is committed already: its hash, and nothing else
/// but the size limit.
pub async fn hash_only<S, E>(mut body: S, limits: &Limits) -> Result<[u8; 32], UploadError>
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: Display,
{
    let mut hasher = Sha256::new();
    let mut bytes = 0u64;
    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(|e| UploadError::Body(e.to_string()))?;
        bytes += chunk.len() as u64;
        if bytes > limits.max_bytes {
            return Err(UploadError::TooLarge(format!(
                "the file is over {} bytes",
                limits.max_bytes
            )));
        }
        hasher.update(&chunk);
    }
    Ok(hasher.finalize().into())
}
