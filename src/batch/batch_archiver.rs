//! Batch archiver — manages start index and archivable files for batch queues.
//!
//! Functionally identical to `IndexedArchiver` but operates on a batch queue
//! where each header entry points to a batch payload rather than a single
//! message. The key difference in the forward archiving path is how the
//! "next write offset" is calculated: for batches, the iterator must exhaust
//! the entire batch (all messages) via `mmapq_batch_iterator_exhaust()` to find
//! `nextPayloadPosition`, whereas the normal archiver reads a single length
//! field after the committed position.
//!
//! **Forward archiving** (`index > current start_index`): walks headers
//! backwards, records the last committed batch payload position per appender,
//! exhausts the batch iterator to find the next write offset, writes that
//! offset to appender_meta, and commits the new start_index atomically.
//!
//! **Backward / undo archiving** (`index < current start_index`): validates
//! all header and payload files covering the range still exist, then commits
//! the lower start_index.
//!
//! **No-op** when `index == current start_index`.
//!
//! The archiver does **not** delete files — `archivable_files()` returns the
//! list, the caller decides what to do with them.
//!
//! Thread-confined (`!Send + !Sync`). One per archiver thread.

use std::ffi::CStr;
use std::marker::PhantomData;

use crate::error::{invalid, map_rc, MmapError};
use crate::ffi;

/// Batch queue archiver. Thread-confined (`!Send + !Sync`).
pub struct IndexedBatchArchiver {
    pub(crate) inner: *mut ffi::IndexedBatchArchiver,
    /// Keeps the read runtime alive through C teardown, independently of the
    /// parent queue; None selects synchronous mapping.
    pub(crate) _runtime: Option<crate::runtime::Runtime>,
    pub(crate) _not_send: PhantomData<*mut ()>,
}

impl IndexedBatchArchiver {
    /// Report whether the queue was created archivable.
    ///
    /// The queue's meta is read on first use and cached on this archiver.
    /// Until the queue's first appender has written its files the answer is
    /// not determinable yet and the call returns `Err(FileNotFound)`,
    /// `Err(NotReady)`, `Err(MapTimedOut)` or `Err(OutOfMemory)` — retry on
    /// this same archiver. `Err(Eio)` (the meta file cannot be opened, e.g.
    /// permission denied) is retryable too, once the cause is fixed.
    /// Only `Err(SchemaMismatch)` and `Err(Corrupt)` are terminal and repeat
    /// on every later call.
    pub fn archivable(&self) -> Result<bool, MmapError> {
        let mut out: libc::c_int = 0;
        // SAFETY: out is a writable local; the owned handle is thread-confined and
        // retains its read runtime for the lazy meta open.
        let rc = unsafe { ffi::mmapq_indexed_batch_archiver_archivable_checked(self.inner, &mut out) };
        if rc != 0 {
            return Err(map_rc(rc));
        }
        Ok(out != 0)
    }

    /// Archive every batch below `index`: `index` becomes the new start index
    /// (the first unarchived batch).
    ///
    /// **Forward** (`index > current start_index`): walks headers backwards,
    /// records the last committed batch per appender, exhausts the batch
    /// iterator to find `nextPayloadPosition`, and commits the new
    /// start_index atomically.
    ///
    /// **Backward / undo** (`index < current start_index`): validates that
    /// all header and payload files still exist, then commits the lower
    /// start_index.
    ///
    /// **No-op** when `index == current start_index`.
    ///
    /// Returns `NotArchivable` if the queue was created with
    /// `archivable(false)`; a queue keeps that setting when it is reopened with
    /// `archivable(true)`. Returns `InvalidArgument` if `index` is outside
    /// `[0, 2^56 - 1]`, or if an undo covers too many files at once.
    ///
    /// **After any other error the start index may have moved already**, so keep
    /// the snapshot for `index` and read the start index again. If it moved,
    /// repeating the call does nothing; the next archive further on makes the
    /// files reclaimable.
    ///
    /// While the queue cannot be opened the open's error is returned, as
    /// from `archivable()`: `FileNotFound` before the queue is created,
    /// `NotReady`, `MapTimedOut`, `OutOfMemory` or `Eio` (retry on this
    /// archiver; for `Eio` fix the cause first), or `SchemaMismatch` /
    /// `Corrupt` (terminal). (Before 0.2.1 these were `InvalidArgument`.)
    pub fn archive_up_to_index(&mut self, index: i64) -> Result<(), MmapError> {
        // SAFETY: The owned, thread-confined handle is exclusively borrowed.
        // Its retained read runtime stays alive during lazy initialization and mapping.
        let rc = unsafe {
            ffi::mmapq_indexed_batch_archiver_archive_up_to_index(self.inner, index)
        };
        if rc != 0 {
            return Err(map_rc(rc));
        }
        Ok(())
    }

    /// List files whose entire content is covered by the archive boundary:
    /// files no live entry can need at the time of the call. Delete them
    /// with `reclaim_files()` (always safe). If you delete, move or
    /// compress them yourself, they are safe provided no undo
    /// (`archive_up_to_index` below the current start index) runs between
    /// this call and your last unlink; an undo that ran before this call
    /// is harmless, because the listing already reflects it.
    ///
    /// The scan matches directory entry names, without validating symlink
    /// targets. Keep the queue directory under library control. A lock or
    /// enumeration failure returns `MmapError::Eio { .. }`. Correct the cause and
    /// retry on this archiver. The listing
    /// is complete: a full result is re-listed with a larger array until it
    /// fits. The listing can fail with `MapTimedOut` if a live-header read
    /// times out during the boundary cap scan.
    pub fn archivable_files(&self) -> Result<Vec<String>, MmapError> {
        // C fills at most `cap` slots and does not say whether more files
        // qualify, so a full result is re-listed with a larger array until
        // it comes back short: the returned listing is complete.
        let mut cap: usize = 1024;
        loop {
            let max = i32::try_from(cap).map_err(|_| MmapError::OutOfMemory)?;
            let mut paths: Vec<*mut libc::c_char> = vec![std::ptr::null_mut(); cap];
            // SAFETY: paths has cap writable slots; C returns at most cap owned strdup strings.
            // The owned handle is thread-confined and retains its read runtime for lazy initialization.
            let count = unsafe { ffi::mmapq_indexed_batch_archiver_archivable_files(self.inner, paths.as_mut_ptr(), max) };
            if count < 0 {
                return Err(map_rc(count));
            }
            let count = count as usize;
            let mut result = Vec::with_capacity(count);
            for &p in &paths[..count] {
                // SAFETY: A non-negative C count denotes initialized, non-null, NUL-terminated
                // strdup results in paths; conversion copies the string before it is freed.
                let s = unsafe { CStr::from_ptr(p).to_string_lossy().into_owned() };
                // SAFETY: This pointer came from C strdup, has been copied into Rust ownership,
                // and is freed exactly once with the matching libc allocator.
                unsafe { libc::free(p as *mut libc::c_void) }
                result.push(s);
            }
            if count < cap {
                return Ok(result);
            }
            cap *= 2;
        }
    }

    /// Delete the files in `marked` that a fresh listing still reports as
    /// archivable, and return how many this call deleted.
    ///
    /// Pass paths exactly as `archivable_files()` returned them; they are
    /// matched by exact string comparison. The re-list and the deletion happen
    /// in one shared hold of the queue's `archive.lock`, so an undo cannot run
    /// in between: a mark that a fresh listing no longer reports — live again
    /// after an undo, or already deleted — is skipped, never deleted. Safe to
    /// call at any time; there is no wait.
    ///
    /// Errors: `InvalidArgument` if a path contains a NUL byte or there are more
    /// than `i32::MAX` marks (nothing is deleted); `MapTimedOut` if a live-header
    /// read timed out during the re-list. `MmapError::Eio { .. }` during locking
    /// or directory enumeration prevents deletion. If an unlink fails,
    /// earlier deletions stand. Correct the cause and retry on this archiver.
    /// The retry re-lists and skips files already deleted.
    pub fn reclaim_files<S: AsRef<str>>(&self, marked: &[S]) -> Result<usize, MmapError> {
        let cstrings: Vec<std::ffi::CString> = marked
            .iter()
            .map(|s| std::ffi::CString::new(s.as_ref()))
            .collect::<Result<_, _>>()
            .map_err(|_| invalid("a file path contains a NUL byte"))?;
        let n = i32::try_from(marked.len()).map_err(|_| invalid("more than i32::MAX files"))?;
        let mut ptrs: Vec<*mut libc::c_char> = cstrings
            .iter()
            .map(|c| c.as_ptr() as *mut libc::c_char)
            .collect();
        // SAFETY: the header documents that the marked array and its strings
        // are only read for the duration of the call, and the CStrings (and
        // the pointer vector backing ptrs) outlive it. The owned handle is
        // thread-confined and retains its read runtime for lazy initialization.
        let rc = unsafe {
            ffi::mmapq_indexed_batch_archiver_reclaim_files(self.inner, ptrs.as_mut_ptr(), n)
        };
        if rc < 0 {
            return Err(map_rc(rc));
        }
        Ok(rc as usize)
    }

    // print_summary is not available for batch archivers — the C function
    // works on an IndexedArchiver type that is not layout-compatible with
    // IndexedBatchArchiver. Use the single-message archiver for summaries.
}

impl Drop for IndexedBatchArchiver {
    fn drop(&mut self) {
        // SAFETY: Drop owns the handle and calls its matching destructor once.
        // The runtime field drops only after this method returns, keeping it alive
        // while C closes the archiver and its asynchronous regions.
        unsafe { ffi::mmapq_indexed_batch_archiver_close(self.inner) }
    }
}

#[cfg(test)]
mod tests {
    use crate::batch::IndexedBatchQueue;
    use crate::queue::QueueConfig;
    use crate::runtime::Runtime;

    fn setup(name: &str) -> (IndexedBatchQueue, super::IndexedBatchArchiver, Runtime) {
        let rt = Runtime::region_mapper().unwrap();
        let dir = std::env::temp_dir().join("mmap-rs-test-batch-archiver").join(name);
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create base dir");
        let q = IndexedBatchQueue::create(
            QueueConfig::new(dir.to_str().unwrap(), "q")
                .write_runtime(&rt)
                .read_runtime(&rt),
        )
        .unwrap();
        let arch = q.create_archiver().unwrap();
        (q, arch, rt)
    }

    #[test]
    fn test_batch_archiver_create_and_close() {
        let (q, arch, _rt) = setup("test_batch_arch_create");
        drop(arch);
        drop(q);
    }

    // archivable_files test removed: requires archivable=1 meta which is not
    // exposed through the public Rust API. Tested in C (test_indexed_batch_archiver.c).
}
