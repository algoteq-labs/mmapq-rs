//! Appender-ID administration: inspect a queue's appender IDs and release
//! the ID of a writer that is dead.
//!
//! A writer killed with SIGKILL never releases its appender ID: the lane's
//! bit stays set in the queue's `appender_id_pool` file, and creating an
//! appender with that ID fails with [`MmapError::IdConflict`] until the ID is
//! released. [`release_dead_appender_id`] does that release; it is the same
//! C module as the `mmapq-ids --unset` operator tool (guide chapter 5,
//! "The --unset restart procedure"), compiled into this crate. It links no
//! queue code and never opens queue metadata, so it works when a damaged
//! meta file would stop the queue from opening.
//!
//! **It does not check ownership or liveness.** Call it only when the
//! process that held the ID is known to be dead (reaped, or a supervisor
//! knows it exited) and nothing can restart that writer while you do it.
//! Releasing the ID of a live process — one that is merely stopped or slow
//! counts as live — lets two writers into one lane and corrupts the queue.
//!
//! After the release, restart the writer with
//! [`IndexedQueue::create_appender_with_id`](crate::IndexedQueue::create_appender_with_id)
//! on the same ID; the join finds the end of its lane and commits nothing.
//!
//! [`MmapError::IdConflict`]: crate::MmapError::IdConflict
//!
//! ```no_run
//! use mmapq::admin::{release_dead_appender_id, Release};
//!
//! // The writer that held ID 7 was SIGKILLed and has been reaped.
//! match release_dead_appender_id("/data", "orders", 7) {
//!     Ok(Release::Released) => println!("ID 7 released"),
//!     Ok(Release::AlreadyFree) => println!("ID 7 was not taken"),
//!     Err(e) if e.bit_cleared() => eprintln!("released, but writeback failed: {e}"),
//!     Err(e) => eprintln!("not released: {e}"),
//! }
//! ```

use std::ffi::CString;
use std::fmt;
use std::io;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::ffi;

/// Number of appender IDs a queue has (0–255).
pub const APPENDER_ID_COUNT: usize = ffi::MMAPQ_APPENDER_ID_ADMIN_COUNT;

/// What [`inspect_appender_ids`] saw for one appender ID.
///
/// These are observations of files, not a coherent snapshot and not proof
/// of ownership: an old modification time does not mean the writer is dead
/// (writes through a mapping need not update it).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppenderIdFacts {
    /// The appender ID (0–255).
    pub id: u8,
    /// The ID's bit is set in the pool: some appender holds it, or held it
    /// and died without releasing it.
    pub taken: bool,
    /// The lane's `appender_meta_<id>` file exists.
    pub has_meta: bool,
    /// Number of the lane's payload files.
    pub payload_files: u64,
    /// Total size in bytes of the lane's payload files.
    pub payload_bytes: u64,
    /// Latest modification time of the lane's files, if it has any.
    pub latest_mtime: Option<SystemTime>,
}

/// Outcome of a successful [`release_dead_appender_id`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Release {
    /// The ID was taken and is now free.
    Released,
    /// The ID was already free; nothing was changed.
    AlreadyFree,
}

/// A failed [`release_dead_appender_id`].
///
/// [`bit_cleared`](ReleaseError::bit_cleared) tells whether the ID was
/// released before the failure: the bit is cleared first and written back
/// after, so a writeback failure can follow a successful release. Do not
/// retry blindly when it is `true` — another appender may already have
/// taken the ID.
#[derive(Debug)]
pub struct ReleaseError {
    error: io::Error,
    bit_cleared: bool,
}

impl ReleaseError {
    /// Whether the ID's bit was cleared before the failure.
    pub fn bit_cleared(&self) -> bool {
        self.bit_cleared
    }

    /// The underlying I/O error (an errno value).
    pub fn io_error(&self) -> &io::Error {
        &self.error
    }
}

impl fmt::Display for ReleaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.bit_cleared {
            write!(f, "appender ID released, but writeback or cleanup failed: {}", self.error)
        } else {
            write!(f, "appender ID not released: {}", self.error)
        }
    }
}

impl std::error::Error for ReleaseError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

fn c_arg(value: &str, what: &str) -> io::Result<CString> {
    CString::new(value).map_err(|_| {
        io::Error::new(io::ErrorKind::InvalidInput, format!("{what} contains a NUL byte"))
    })
}

fn c_path(path: &Path) -> io::Result<CString> {
    let s = path.to_str().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "directory is not valid UTF-8")
    })?;
    c_arg(s, "directory")
}

/// List what is on disk for every appender ID of a queue.
///
/// `directory` is the queue's base directory and `queue` its name (one
/// path component). Works for single-message and batch queues and never
/// changes a file. Returns the 256 IDs in order.
///
/// Errors are I/O errors carrying the errno: for example `NotFound` when the
/// queue or its pool file does not exist, or `InvalidInput` (EINVAL) for an
/// invalid queue name or a malformed pool file.
pub fn inspect_appender_ids(
    directory: impl AsRef<Path>,
    queue: &str,
) -> io::Result<Vec<AppenderIdFacts>> {
    let dir = c_path(directory.as_ref())?;
    let q = c_arg(queue, "queue name")?;
    let mut facts = vec![ffi::MmapqAppenderIdFacts::default(); APPENDER_ID_COUNT];
    // SAFETY: dir and q are NUL-terminated and outlive the call; facts holds
    // exactly MMAPQ_APPENDER_ID_ADMIN_COUNT writable elements of the C layout
    // (#[repr(C)], checked by tests/admin.rs), as the C function requires.
    let error = unsafe {
        ffi::mmapq_appender_id_admin_inspect(dir.as_ptr(), q.as_ptr(), facts.as_mut_ptr())
    };
    if error != 0 {
        return Err(io::Error::from_raw_os_error(error));
    }
    Ok(facts
        .iter()
        .enumerate()
        .map(|(id, f)| AppenderIdFacts {
            id: id as u8,
            taken: f.taken != 0,
            has_meta: f.has_meta != 0,
            payload_files: f.payload_files,
            payload_bytes: f.payload_bytes,
            latest_mtime: if f.has_mtime == 0 {
                None
            } else if f.latest_mtime >= 0 {
                UNIX_EPOCH.checked_add(Duration::from_secs(f.latest_mtime as u64))
            } else {
                UNIX_EPOCH.checked_sub(Duration::from_secs(f.latest_mtime.unsigned_abs()))
            },
        })
        .collect())
}

/// Release the appender ID of a writer that is **dead**.
///
/// Clears the ID's bit in the queue's `appender_id_pool` (a compare-and-swap
/// that keeps every other bit) and writes it back synchronously. Returns
/// [`Release::Released`] when the ID was taken, [`Release::AlreadyFree`]
/// when it was not (nothing is written then).
///
/// This does not verify that the holder is dead — see the
/// [module documentation](self). The caller must know the process exited and
/// must stop it from being restarted until this returns.
pub fn release_dead_appender_id(
    directory: impl AsRef<Path>,
    queue: &str,
    id: u8,
) -> Result<Release, ReleaseError> {
    let no_change = |error| ReleaseError { error, bit_cleared: false };
    let dir = c_path(directory.as_ref()).map_err(no_change)?;
    let q = c_arg(queue, "queue name").map_err(no_change)?;
    let mut released: libc::c_int = 0;
    // SAFETY: dir and q are NUL-terminated and outlive the call; released is
    // a valid, writable c_int for the call's duration.
    let error = unsafe {
        ffi::mmapq_appender_id_admin_release(
            dir.as_ptr(),
            q.as_ptr(),
            libc::c_uint::from(id),
            &mut released,
        )
    };
    if error != 0 {
        return Err(ReleaseError {
            error: io::Error::from_raw_os_error(error),
            bit_cleared: released != 0,
        });
    }
    Ok(if released != 0 { Release::Released } else { Release::AlreadyFree })
}
