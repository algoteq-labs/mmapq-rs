//! The reader contract after a full archive (second release review RCR-03).
//!
//! Tuples are (start_index, last_index): (0, 0); archive up to 1 → a reused
//! reader keeps its cached tail (1, 0), a fresh reader sees no live entry
//! (1, -1); one more append → both (1, 1). Same for the batch queue. See
//! `IndexedReader::last_index` and guide chapter 4.

use mmapq::{IndexedBatchQueue, IndexedQueue, QueueConfig, Runtime, RuntimeConfig};

fn temp_dir(tag: &str) -> String {
    let dir = std::env::temp_dir().join(format!("mmap-fullarch-{}-{}", tag, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.to_str().unwrap().to_string()
}

// covers: IndexedReader::last_index
// covers: IndexedReader::start_index
#[test]
fn single_last_index_after_full_archive() {
    let rt = Runtime::new(RuntimeConfig::new().name("fullarch-s")).unwrap();
    let dir = temp_dir("single");
    let q = IndexedQueue::create(
        QueueConfig::new(&dir, "q").write_runtime(&rt).read_runtime(&rt).archivable(true),
    )
    .unwrap();
    let mut a = q.create_appender().unwrap();
    assert_eq!(a.append(b"x").unwrap(), 0);
    let mut cached = q.create_reader().unwrap();
    assert_eq!((cached.start_index().unwrap(), cached.last_index().unwrap()), (0, 0));

    let mut arch = q.create_archiver().unwrap();
    arch.archive_up_to_index(1).unwrap();
    let mut fresh = q.create_reader().unwrap();
    assert_eq!((cached.start_index().unwrap(), cached.last_index().unwrap()), (1, 0));
    assert_eq!((fresh.start_index().unwrap(), fresh.last_index().unwrap()), (1, -1));

    assert_eq!(a.append(b"y").unwrap(), 1);
    assert_eq!((cached.start_index().unwrap(), cached.last_index().unwrap()), (1, 1));
    assert_eq!((fresh.start_index().unwrap(), fresh.last_index().unwrap()), (1, 1));
    drop((a, cached, fresh, arch, q));
    let _ = std::fs::remove_dir_all(&dir);
}

// covers: IndexedBatchReader::last_index
// covers: IndexedBatchReader::start_index
#[test]
fn batch_last_index_after_full_archive() {
    let rt = Runtime::new(RuntimeConfig::new().name("fullarch-b")).unwrap();
    let dir = temp_dir("batch");
    let q = IndexedBatchQueue::create(
        QueueConfig::new(&dir, "q").write_runtime(&rt).read_runtime(&rt).archivable(true),
    )
    .unwrap();
    let mut a = q.create_appender().unwrap();
    assert_eq!(a.append_and_commit(b"x").unwrap(), 0);
    let mut cached = q.create_reader().unwrap();
    assert_eq!((cached.start_index().unwrap(), cached.last_index().unwrap()), (0, 0));

    let mut arch = q.create_archiver().unwrap();
    arch.archive_up_to_index(1).unwrap();
    let mut fresh = q.create_reader().unwrap();
    assert_eq!((cached.start_index().unwrap(), cached.last_index().unwrap()), (1, 0));
    assert_eq!((fresh.start_index().unwrap(), fresh.last_index().unwrap()), (1, -1));

    assert_eq!(a.append_and_commit(b"y").unwrap(), 1);
    assert_eq!((cached.start_index().unwrap(), cached.last_index().unwrap()), (1, 1));
    assert_eq!((fresh.start_index().unwrap(), fresh.last_index().unwrap()), (1, 1));
    drop((a, cached, fresh, arch, q));
    let _ = std::fs::remove_dir_all(&dir);
}
