//! 0.2.1: `archive_up_to_index` on a queue it cannot open returns the open's
//! own error — `FileNotFound` before the queue is created, `SchemaMismatch`
//! for the wrong queue type — not `InvalidArgument`, and the same archiver
//! succeeds once the queue exists. `InvalidArgument` stays for an index out
//! of range and a queue that is not archivable.

use mmapq::batch::IndexedBatchQueue;
use mmapq::error::MmapError;
use mmapq::queue::QueueConfig;
use mmapq::runtime::Runtime;
use mmapq::IndexedQueue;

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir()
        .join(format!("mmap-rs-archive-open-{}", std::process::id()))
        .join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create scratch dir");
    dir
}

fn config(base: &std::path::Path, rt: &Runtime) -> QueueConfig {
    QueueConfig::new(base.to_str().unwrap(), "q")
        .write_runtime(rt)
        .read_runtime(rt)
        .archivable(true)
}

#[test]
fn single_not_created_is_file_not_found_then_succeeds() {
    let base = scratch("single");
    let rt = Runtime::region_mapper().unwrap();
    let q = IndexedQueue::create(config(&base, &rt)).unwrap();
    let mut ar = q.create_archiver().unwrap();
    let r = ar.archive_up_to_index(1);
    assert!(matches!(r, Err(MmapError::FileNotFound)), "expected FileNotFound, got {r:?}");
    // A queue directory without a meta file is the same case.
    std::fs::create_dir_all(base.join("q")).unwrap();
    let r = ar.archive_up_to_index(1);
    assert!(matches!(r, Err(MmapError::FileNotFound)), "expected FileNotFound, got {r:?}");
    let mut a = q.create_appender().unwrap();
    for i in 0..3 {
        assert_eq!(a.append(b"m").unwrap(), i);
    }
    drop(a);
    ar.archive_up_to_index(1).unwrap(); // retryable on the same archiver
    assert!(matches!(ar.archive_up_to_index(-1), Err(MmapError::InvalidArgument(_))));
}

#[test]
fn batch_not_created_is_file_not_found_then_succeeds() {
    let base = scratch("batch");
    let rt = Runtime::region_mapper().unwrap();
    let q = IndexedBatchQueue::create(config(&base, &rt)).unwrap();
    let mut ar = q.create_archiver().unwrap();
    let r = ar.archive_up_to_index(1);
    assert!(matches!(r, Err(MmapError::FileNotFound)), "expected FileNotFound, got {r:?}");
    let mut a = q.create_appender().unwrap();
    for b in 0..3i64 {
        let mut w = a.start_batch().unwrap();
        w.append(b"m").unwrap();
        assert_eq!(w.commit().unwrap(), b);
    }
    drop(a);
    ar.archive_up_to_index(1).unwrap();
}

#[test]
fn batch_archiver_on_a_single_queue_is_schema_mismatch() {
    let base = scratch("schema");
    let rt = Runtime::region_mapper().unwrap();
    {
        let q = IndexedQueue::create(config(&base, &rt)).unwrap();
        let mut a = q.create_appender().unwrap();
        a.append(b"m").unwrap();
    }
    let bq = IndexedBatchQueue::create(config(&base, &rt)).unwrap();
    let mut ar = bq.create_archiver().unwrap();
    let r = ar.archive_up_to_index(1);
    assert!(matches!(r, Err(MmapError::SchemaMismatch)), "expected SchemaMismatch, got {r:?}");
}
