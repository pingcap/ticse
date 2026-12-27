// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Synchronous reads from async-backed files return the missing file range.
//! Each retry can reuse ranges loaded during the same operation.

use std::{
    cell::{Cell, RefCell},
    fmt,
    sync::Arc,
    time::Instant,
};

use bytes::Bytes;

use super::{Error, Result, file::File};
use crate::metrics::ENGINE_DEFERRED_READ_DURATION;

/// Which reader owns the failure policy for a deferred file read.
#[derive(Clone, Copy)]
pub(super) enum FillOrigin {
    Value,
    CurrentSstBlock,
    OldSstBlock,
}

/// The file, offset, and byte length required to complete a read.
#[derive(Clone)]
pub struct FileRange {
    file: Arc<dyn File>,
    offset: u64,
    length: usize,
    origin: FillOrigin,
    owner: Option<Arc<()>>,
}

impl FileRange {
    pub(super) fn with_origin(self, origin: FillOrigin) -> Self {
        Self { origin, ..self }
    }

    async fn load(&self) -> Result<Bytes> {
        let bytes = self.file.read_async(self.offset, self.length).await?;
        if bytes.len() != self.length {
            return Err(Error::InvalidFileSize);
        }
        Ok(bytes)
    }
}

impl fmt::Debug for FileRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileRange")
            .field("file", &self.file.id())
            .field("offset", &self.offset)
            .field("length", &self.length)
            .finish()
    }
}

thread_local! {
    static CAN_RETRY: Cell<bool> = const { Cell::new(false) };
}

/// Whether this thread runs an operation of [`with_not_ready_retry`].
pub(super) fn can_retry() -> bool {
    CAN_RETRY.get()
}

fn run_retryable<T>(operation: impl FnOnce() -> T) -> T {
    let outer = CAN_RETRY.replace(true);
    tikv_util::defer!(CAN_RETRY.set(outer));
    operation()
}

/// Runs a step that can't return [`Error::NotReady`], such as a constructor,
/// inside an operation that can. Its reads of local files wait on this thread.
pub(super) fn run_blocking<T>(step: impl FnOnce() -> T) -> T {
    let outer = CAN_RETRY.replace(false);
    tikv_util::defer!(CAN_RETRY.set(outer));
    step()
}

tokio::task_local! {
    static READS: RefCell<FilledReads>;
}

/// A replayable step may need several ranges even when IA bypasses cache
/// admission.
#[derive(Default)]
struct FilledReads {
    filled: Vec<(FileRange, Bytes)>,
}

impl FilledReads {
    fn run<T>(&mut self, operation: impl FnOnce() -> T) -> T {
        READS.sync_scope(RefCell::new(std::mem::take(self)), || {
            let result = run_retryable(operation);
            *self = READS.with(RefCell::take);
            result
        })
    }

    async fn load_range(&mut self, not_ready: FileRange) -> Result<()> {
        let began = Instant::now();
        let loaded = not_ready.load().await;
        if not_ready.file.is_sync() {
            ENGINE_DEFERRED_READ_DURATION.observe(began.elapsed().as_secs_f64());
        }
        let bytes = match (loaded, not_ready.origin) {
            (Ok(bytes), _) => bytes,
            (Err(err), FillOrigin::CurrentSstBlock) => {
                panic!("failed to load block: {}, {:?}", err, not_ready)
            }
            (Err(err), FillOrigin::OldSstBlock) => {
                panic!("failed to seek old-version block: {}, {:?}", err, not_ready)
            }
            (Err(err), FillOrigin::Value) => return Err(err),
        };
        self.filled.push((not_ready, bytes));
        Ok(())
    }
}

/// Runs a synchronous operation. On [`Error::NotReady`], loads the requested
/// file range and retries. The operation must resume or safely repeat its
/// last step. Other operation errors propagate immediately.
pub async fn with_not_ready_retry<T>(mut operation: impl FnMut() -> Result<T>) -> Result<T> {
    let mut not_ready = match run_retryable(&mut operation) {
        Err(Error::NotReady(not_ready)) => not_ready,
        result => return result,
    };
    let mut reads = FilledReads::default();
    loop {
        reads.load_range(not_ready).await?;
        match reads.run(&mut operation) {
            Err(Error::NotReady(next)) => not_ready = next,
            result => return result,
        }
    }
}

/// Identifies fills requested by suspended row navigation, even when the caller
/// starts a new retry scope or replays other reads before resuming it.
#[derive(Default)]
pub(crate) struct FillOwner(Arc<()>);

impl FillOwner {
    pub(crate) fn track(&self, range: &mut FileRange) {
        range.owner = Some(self.0.clone());
    }

    /// A composite step can require multiple fills before it succeeds.
    /// Release those fills together and leave the caller's reads intact.
    pub(crate) fn release(&self) {
        let _ = READS.try_with(|reads| {
            reads.borrow_mut().filled.retain(|(range, _)| {
                range
                    .owner
                    .as_ref()
                    .is_none_or(|owner| !Arc::ptr_eq(owner, &self.0))
            });
        });
    }
}

// The same backing file may be reached through a newly positioned child.
fn replayed(file: &Arc<dyn File>, offset: u64, length: usize) -> Option<Bytes> {
    READS
        .try_with(|reads| {
            reads
                .borrow()
                .filled
                .iter()
                .rev()
                .find_map(|(not_ready, bytes)| {
                    (not_ready.offset == offset
                        && not_ready.length == length
                        && Arc::ptr_eq(&not_ready.file, file))
                    .then(|| bytes.clone())
                })
        })
        .ok()
        .flatten()
}

fn read_cached(file: &Arc<dyn File>, buf: &mut [u8], offset: u64) -> Result<()> {
    if file.try_read_cached(buf, offset)? {
        return Ok(());
    }
    Err(Error::NotReady(FileRange {
        file: file.clone(),
        offset,
        length: buf.len(),
        origin: FillOrigin::Value,
        owner: None,
    }))
}

pub(super) fn read(file: &Arc<dyn File>, offset: u64, length: usize) -> Result<Bytes> {
    if !file.defers_misses() {
        return file.read(offset, length);
    }
    if let Some(bytes) = replayed(file, offset, length) {
        return Ok(bytes);
    }
    let mut bytes = vec![0; length];
    read_cached(file, &mut bytes, offset)?;
    Ok(bytes.into())
}

/// Reads the meta (index, filter) of a table. Files that aren't local keep it
/// on the local disk and serve it themselves.
pub(super) fn read_table_meta(file: &Arc<dyn File>, offset: u64, length: usize) -> Result<Bytes> {
    if file.is_sync() {
        read(file, offset, length)
    } else {
        file.read_table_meta(offset, length)
    }
}

pub(super) fn read_at(file: &Arc<dyn File>, buf: &mut [u8], offset: u64) -> Result<()> {
    if !file.defers_misses() {
        return file.read_at(buf, offset);
    }
    if let Some(bytes) = replayed(file, offset, buf.len()) {
        buf.copy_from_slice(&bytes);
        return Ok(());
    }
    read_cached(file, buf, offset)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::file::InMemFile;

    #[tokio::test]
    async fn cold_range_returns_not_ready_outside_a_retry_scope() {
        let file: Arc<dyn File> =
            Arc::new(InMemFile::new_async_only(1, Bytes::from_static(b"abc")));
        let mut buf = [0; 2];
        assert!(matches!(read(&file, 1, 2), Err(Error::NotReady(_))));
        assert!(matches!(
            read_at(&file, &mut buf, 1),
            Err(Error::NotReady(_))
        ));
        // Replaying the second miss still needs the first range.
        let owner = FillOwner::default();
        with_not_ready_retry(|| {
            assert_eq!(read(&file, 0, 1)?.as_ref(), b"a");
            let mut result = read_at(&file, &mut buf, 1);
            if let Err(Error::NotReady(range)) = &mut result {
                owner.track(range);
            }
            result?;
            owner.release();
            assert!(replayed(&file, 1, 2).is_none());
            assert_eq!(replayed(&file, 0, 1).unwrap().as_ref(), b"a");
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(&buf, b"bc");
    }
}
