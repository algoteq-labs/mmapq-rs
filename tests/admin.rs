//! mmapq::admin: inspect appender IDs and release the ID of a dead writer.
//!
//! The restart test runs the real case: a child process (this test binary,
//! re-executed) holds appender ID 7 with an uncommitted message and is
//! killed with SIGKILL. Its ID stays taken (IdConflict) until
//! release_dead_appender_id releases it; then the same ID rejoins, finds the
//! uncommitted message, and commits it.

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use mmapq::admin::{inspect_appender_ids, release_dead_appender_id, Release, APPENDER_ID_COUNT};
use mmapq::types::{NextMove, PollResult};
use mmapq::{IndexedQueue, MmapError, QueueConfig, Runtime};

const CHILD_ENV: &str = "MMAPQ_ADMIN_TEST_CHILD_DIR";

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("mmap-admin-{}-{}", tag, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn open(dir: &Path, rt: &Runtime) -> IndexedQueue {
    IndexedQueue::create(
        QueueConfig::new(dir.to_str().unwrap(), "q")
            .write_runtime(rt)
            .read_runtime(rt),
    )
    .unwrap()
}

/// The child side: does nothing unless the parent set CHILD_ENV. Holds ID 7
/// with one uncommitted message, says READY, and waits to be killed (at
/// most 60 s).
#[test]
fn child_writer_holding_id_7() {
    let Ok(dir) = std::env::var(CHILD_ENV) else { return };
    let rt = Runtime::region_mapper().unwrap();
    let q = open(&PathBuf::from(dir), &rt);
    let mut a = q.create_appender_with_id(7).unwrap();
    a.append(b"committed").unwrap();
    a.append_uncommitted(b"left over").unwrap();
    println!("\nREADY"); // libtest may print "test <name> ... " first
    // Killed long before this; exiting closes the pipe, so a parent that
    // missed READY fails instead of waiting forever.
    std::thread::sleep(std::time::Duration::from_secs(60));
    std::process::exit(3);
}

fn run_child_and_kill(dir: &Path) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_writer_holding_id_7", "--nocapture", "--test-threads=1"])
        .env(CHILD_ENV, dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let out = child.stdout.take().unwrap();
    let ready = BufReader::new(out).lines().any(|l| l.map(|l| l.trim_end().ends_with("READY")).unwrap_or(false));
    assert!(ready, "child never reported READY");
    child.kill().unwrap(); // SIGKILL
    let status = child.wait().unwrap();
    assert!(!status.success(), "child must die by the signal");
}

// covers: inspect_appender_ids
// covers: release_dead_appender_id
#[test]
fn killed_writer_id_released_then_rejoined() {
    let dir = temp_dir("restart");
    run_child_and_kill(&dir);

    let rt = Runtime::region_mapper().unwrap();
    let q = open(&dir, &rt);
    assert!(matches!(q.create_appender_with_id(7), Err(MmapError::IdConflict)));

    let facts = inspect_appender_ids(&dir, "q").unwrap();
    assert_eq!(facts.len(), APPENDER_ID_COUNT);
    assert_eq!(facts[7].id, 7);
    assert!(facts[7].taken && facts[7].has_meta && facts[7].payload_files >= 1);
    assert!(facts[7].latest_mtime.is_some());
    assert!(facts.iter().filter(|f| f.taken).count() == 1);

    assert_eq!(release_dead_appender_id(&dir, "q", 7).unwrap(), Release::Released);
    assert!(!inspect_appender_ids(&dir, "q").unwrap()[7].taken);
    assert_eq!(release_dead_appender_id(&dir, "q", 7).unwrap(), Release::AlreadyFree);

    // The same lane rejoins; the dead run's uncommitted message is found
    // (the join commits nothing) and the application commits it.
    let mut a = q.create_appender_with_id(7).unwrap();
    let offset = {
        let mut it = a.uncommitted_iter().unwrap();
        let (offset, data) = it.next().unwrap().expect("the dead run's uncommitted message");
        assert_eq!(data, b"left over");
        assert!(it.next().unwrap().is_none());
        offset
    };
    assert_eq!(a.commit(offset).unwrap(), 1);

    let mut p = q.create_poller().unwrap();
    let mut seen = Vec::new();
    while p
        .poll(|_i, _aid, data| {
            seen.push(data.to_vec());
            NextMove::Advance
        })
        .unwrap()
        == PollResult::Advanced
    {}
    assert_eq!(seen, vec![b"committed".to_vec(), b"left over".to_vec()]);
}

// covers: inspect_appender_ids
// covers: release_dead_appender_id
// covers: ReleaseError::bit_cleared
// covers: ReleaseError::io_error
#[test]
fn admin_errors_carry_the_errno() {
    let dir = temp_dir("errors");
    let e = inspect_appender_ids(&dir, "absent").unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::NotFound);
    let e = inspect_appender_ids(&dir, "a/b").unwrap_err();
    assert_eq!(e.raw_os_error(), Some(libc::EINVAL));
    let e = release_dead_appender_id(&dir, "absent", 3).unwrap_err();
    assert!(!e.bit_cleared());
    assert_eq!(e.io_error().kind(), std::io::ErrorKind::NotFound);
    assert!(e.to_string().starts_with("appender ID not released"));
    let e = inspect_appender_ids(&dir, "nul\0name").unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::InvalidInput);
}

/// The Rust struct must match the C MmapqAppenderIdFacts layout.
#[test]
fn facts_layout_matches_c() {
    use mmapq::ffi::MmapqAppenderIdFacts as F;
    use std::mem::{align_of, size_of};
    // `offset_of!` needs Rust 1.77; the crate supports 1.75.
    // SAFETY: all-zero is a valid value for every field (integers only).
    let f: F = unsafe { std::mem::zeroed() };
    let at = |field: usize| field - std::ptr::addr_of!(f) as usize;
    assert_eq!(size_of::<F>(), 40);
    assert_eq!(align_of::<F>(), 8);
    assert_eq!(at(std::ptr::addr_of!(f.has_meta) as usize), 4);
    assert_eq!(at(std::ptr::addr_of!(f.payload_files) as usize), 8);
    assert_eq!(at(std::ptr::addr_of!(f.payload_bytes) as usize), 16);
    assert_eq!(at(std::ptr::addr_of!(f.has_mtime) as usize), 24);
    assert_eq!(at(std::ptr::addr_of!(f.latest_mtime) as usize), 32);
}
