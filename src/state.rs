//! Crash-safe sidecar for resume metadata.
//!
//! The partial object and this JSON live next to the destination. The rename
//! of `*.part` onto the destination is the commit point; the sidecar is
//! removed after that rename.

use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use crate::error::Error;
use crate::http::{resume_validator, SegmentPlan};

const STATE_VERSION: u8 = 2;

static TEMP_FILE_ID: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct DownloadState {
    pub(crate) version: u8,
    pub(crate) url: String,
    pub(crate) etag: Option<String>,
    pub(crate) last_modified: Option<String>,
    pub(crate) total_size: Option<u64>,
    pub(crate) completed: bool,
    #[serde(default)]
    pub(crate) segments: Vec<SegmentRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct SegmentRecord {
    pub(crate) start: u64,
    pub(crate) end: Option<u64>,
    pub(crate) cursor: u64,
}

impl From<&SegmentPlan> for SegmentRecord {
    fn from(plan: &SegmentPlan) -> Self {
        Self {
            start: plan.start,
            end: plan.end,
            cursor: plan.cursor,
        }
    }
}

impl SegmentRecord {
    fn into_plan(self) -> Option<SegmentPlan> {
        if self.cursor < self.start {
            return None;
        }
        if self
            .end
            .is_some_and(|end| self.cursor > end.saturating_add(1))
        {
            return None;
        }
        Some(SegmentPlan {
            start: self.start,
            end: self.end,
            cursor: self.cursor,
        })
    }
}

pub(crate) enum Resume {
    Fresh,
    Finalize,
    Continue {
        etag: Option<String>,
        last_modified: Option<String>,
        total_size: Option<u64>,
        segments: Vec<SegmentPlan>,
    },
}

pub(crate) fn read_state(path: &Path) -> Result<Option<DownloadState>, Error> {
    match std::fs::read(path) {
        Ok(bytes) => Ok(serde_json::from_slice(&bytes).ok()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn write_state(path: &Path, state: &DownloadState) -> Result<(), Error> {
    let bytes = serde_json::to_vec(state)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "state is not valid JSON"))?;
    let id = TEMP_FILE_ID.fetch_add(1, Ordering::Relaxed);
    let temp_path = append_suffix(path, &format!(".tmp-{}-{id}", process::id()));
    let result = (|| -> Result<(), Error> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp_path)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&temp_path, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temp_path);
    }
    result
}

pub(crate) fn decide_resume(
    url: &str,
    partial: &Path,
    state_path: &Path,
    state: Option<DownloadState>,
) -> Resume {
    let Some(state) = state else {
        let _ = clear_partial(partial, state_path);
        return Resume::Fresh;
    };

    if state.version == 0 || state.version > STATE_VERSION || state.url != url {
        let _ = clear_partial(partial, state_path);
        return Resume::Fresh;
    }

    let partial_len = file_size(partial);
    if state.completed {
        let intact = partial_len.is_some_and(|len| {
            len > 0
                && state.total_size.is_none_or(|total| len == total)
                && state.segments.iter().all(|segment| segment.cursor <= len)
        });
        return if intact || state.total_size == Some(0) {
            Resume::Finalize
        } else {
            let _ = clear_partial(partial, state_path);
            Resume::Fresh
        };
    }

    let Some(partial_len) = partial_len else {
        let _ = clear_partial(partial, state_path);
        return Resume::Fresh;
    };

    if state.segments.is_empty() {
        return resume_prefix(partial, state_path, partial_len, state);
    }

    if resume_validator(state.etag.as_deref(), state.last_modified.as_deref()).is_none()
        || state.total_size.is_some_and(|total| partial_len != total)
        || state
            .segments
            .iter()
            .any(|segment| segment.cursor > partial_len)
    {
        let _ = clear_partial(partial, state_path);
        return Resume::Fresh;
    }

    let mut segments = Vec::with_capacity(state.segments.len());
    for record in state.segments {
        let Some(plan) = record.into_plan() else {
            let _ = clear_partial(partial, state_path);
            return Resume::Fresh;
        };
        segments.push(plan);
    }

    if segments.iter().all(SegmentPlan::is_complete)
        && state.total_size.is_none_or(|total| {
            segments
                .last()
                .and_then(|segment| segment.end)
                .is_some_and(|end| end.saturating_add(1) == total)
        })
    {
        return Resume::Finalize;
    }

    Resume::Continue {
        etag: state.etag,
        last_modified: state.last_modified,
        total_size: state.total_size,
        segments,
    }
}

fn resume_prefix(
    partial: &Path,
    state_path: &Path,
    partial_len: u64,
    state: DownloadState,
) -> Resume {
    if resume_validator(state.etag.as_deref(), state.last_modified.as_deref()).is_none()
        || partial_len == 0
    {
        let _ = clear_partial(partial, state_path);
        return Resume::Fresh;
    }

    if let Some(total) = state.total_size {
        if partial_len > total {
            let _ = clear_partial(partial, state_path);
            return Resume::Fresh;
        }
        if partial_len == total {
            return Resume::Finalize;
        }
        return Resume::Continue {
            segments: vec![SegmentPlan {
                start: 0,
                end: Some(total - 1),
                cursor: partial_len,
            }],
            etag: state.etag,
            last_modified: state.last_modified,
            total_size: state.total_size,
        };
    }

    Resume::Continue {
        segments: vec![SegmentPlan {
            start: 0,
            end: None,
            cursor: partial_len,
        }],
        etag: state.etag,
        last_modified: state.last_modified,
        total_size: None,
    }
}

pub(crate) fn snapshot_state(
    url: &str,
    etag: Option<&str>,
    last_modified_value: Option<&str>,
    total_size: Option<u64>,
    completed: bool,
    segments: &[SegmentPlan],
) -> DownloadState {
    DownloadState {
        version: STATE_VERSION,
        url: url.to_owned(),
        etag: etag.map(str::to_owned),
        last_modified: last_modified_value.map(str::to_owned),
        total_size,
        completed,
        segments: segments.iter().map(SegmentRecord::from).collect(),
    }
}

pub(crate) fn remove_if_exists(path: &Path) -> io::Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

pub(crate) fn clear_partial(partial: &Path, state: &Path) -> Result<(), Error> {
    remove_if_exists(partial)?;
    if !state.as_os_str().is_empty() {
        remove_if_exists(state)?;
    }
    Ok(())
}

pub(crate) fn finalize_download(
    partial: &Path,
    state: &Path,
    destination: &Path,
) -> Result<(), Error> {
    if file_is_present(destination) {
        remove_if_exists(partial)?;
        remove_if_exists(state)?;
        return Ok(());
    }

    std::fs::rename(partial, destination)?;
    sync_parent(destination);
    remove_if_exists(state)?;
    Ok(())
}

#[cfg(unix)]
fn sync_parent(path: &Path) {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let _ = std::fs::File::open(parent).and_then(|directory| directory.sync_all());
}

#[cfg(not(unix))]
fn sync_parent(_path: &Path) {}

pub(crate) fn file_is_present(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|metadata| metadata.is_file() && metadata.len() > 0)
}

pub(crate) fn file_size(path: &Path) -> Option<u64> {
    std::fs::metadata(path)
        .ok()
        .filter(|metadata| metadata.is_file())
        .map(|metadata| metadata.len())
}

pub(crate) fn append_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut result = path.as_os_str().to_os_string();
    result.push(suffix);
    result.into()
}
