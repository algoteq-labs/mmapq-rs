//! A queue that cannot be read is reported, never taken for an empty or a new
//! one, and a position taken before the queue exists holds. Both queue types.
//! The full set of cases is in the C suite (`test/test_position_errors.c`);
//! these tests cover what the wrapper makes of C's answers.

use std::path::{Path, PathBuf};

use mmapq::batch::IndexedBatchQueue;
use mmapq::error::MmapError;
use mmapq::queue::QueueConfig;
use mmapq::types::{NextMove, PollResult};
use mmapq::IndexedQueue;

const REGION: i32 = 32 * 1024;
const PER_FILE: i64 = REGION as i64 / 8; // headers in one header file
const COUNT: i64 = 2 * PER_FILE + 100; // three header files

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join("mmap-rs-position-errors").join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create scratch dir");
    dir
}

fn config(base: &Path) -> QueueConfig {
    QueueConfig::new(base.to_str().unwrap(), "q")
        .region_size(REGION)
        .max_file_size(REGION as i64)
        .timeout(2_000_000_000)
}

/// Runs `f` while `file` is a symlink to itself, so that opening it fails.
fn unreadable<T>(base: &Path, file: &str, f: impl FnOnce() -> T) -> T {
    let path = base.join("q").join(file);
    let aside = base.join("q").join(format!("{file}.aside"));
    std::fs::rename(&path, &aside).unwrap();
    std::os::unix::fs::symlink(file, &path).unwrap();
    let result = f();
    std::fs::remove_file(&path).unwrap();
    std::fs::rename(&aside, &path).unwrap();
    result
}

macro_rules! assert_eio {
    ($e:expr) => {
        let r = $e;
        assert!(matches!(r, Err(MmapError::Eio { .. })), "expected Eio, got {r:?}");
    };
}

macro_rules! both_queue_types {
    ($name:ident, $queue:ident, $append:ident, $last:ident, $cursor:ident, $poll:expr) => {
        mod $name {
            use super::*;

            fn fill(base: &Path, archivable: bool, count: i64, archive: i64) {
                let q = $queue::create(config(base).archivable(archivable)).unwrap();
                let mut a = q.create_appender().unwrap();
                for i in 0..count {
                    assert_eq!(a.$append(b"message").unwrap(), i);
                }
                if archive > 0 {
                    q.create_archiver().unwrap().archive_up_to_index(archive).unwrap();
                }
            }

            #[test]
            fn an_unreadable_header_file_is_an_error() {
                let base = scratch(concat!(stringify!($name), "-header"));
                fill(&base, false, COUNT, 0);
                let q = $queue::create(config(&base)).unwrap();
                let mut p = q.create_poller().unwrap();
                let mut r = q.create_reader().unwrap();
                assert!(p.move_to_index(17).unwrap());
                unreadable(&base, "header_1", || {
                    assert_eio!(p.move_to_end());
                    assert_eio!(p.$last());
                    assert_eio!(p.move_to_index(PER_FILE + 1));
                    assert_eio!(p.exists(PER_FILE));
                    assert_eio!(r.last_index());
                    assert_eq!(p.$cursor(), 17);
                    assert!(!p.move_to_index(COUNT + PER_FILE).unwrap(), "no such position");
                    assert_eq!(p.start_index().unwrap(), 0);
                    assert!(p.move_to_index(PER_FILE).unwrap(), "the one before is committed");
                    assert_eio!($poll(&mut p));
                });
                p.move_to_end().unwrap();
                assert_eq!(p.$cursor(), COUNT);
                assert_eq!($poll(&mut p).unwrap(), (PollResult::EndOfStream, -1));
                assert_eq!(r.last_index().unwrap(), COUNT - 1);
            }

            #[test]
            fn an_unreadable_queue_is_not_a_new_one() {
                let base = scratch(concat!(stringify!($name), "-meta"));
                fill(&base, true, 20, 5);
                let q = $queue::create(config(&base)).unwrap();
                let mut p = q.create_poller().unwrap();
                let mut r = q.create_reader().unwrap();
                unreadable(&base, "meta", || {
                    assert_eio!(p.start_index());
                    assert_eio!(p.move_to_index(0));
                    assert_eio!(p.move_to_start());
                    assert_eio!(p.move_to_end());
                    assert_eio!(r.start_index());
                    assert_eio!(r.last_index());
                });
                assert_eq!(p.start_index().unwrap(), 5);
                assert_eq!((r.start_index().unwrap(), r.last_index().unwrap()), (5, 19));
                assert!(!p.move_to_index(0).unwrap(), "archived");
            }

            #[test]
            fn a_position_taken_before_the_queue_exists_holds() {
                let base = scratch(concat!(stringify!($name), "-before"));
                let q = $queue::create(config(&base).archivable(true)).unwrap();
                let mut p = q.create_poller().unwrap();
                let mut r = q.create_reader().unwrap();
                assert_eq!((r.start_index().unwrap(), r.last_index().unwrap()), (0, -1));
                assert_eq!(p.start_index().unwrap(), 0);
                assert!(!p.$last().unwrap());
                assert!(!p.exists(0).unwrap());
                assert!(p.move_to_index(0).unwrap());
                fill(&base, true, 20, 5);
                assert_eq!($poll(&mut p).unwrap(), (PollResult::Archived, -1));
                p.move_to_start().unwrap();
                assert_eq!($poll(&mut p).unwrap(), (PollResult::Advanced, 5));
            }

            #[test]
            fn refusals_have_their_own_variant() {
                let base = scratch(concat!(stringify!($name), "-codes"));
                let q = $queue::create(config(&base)).unwrap();
                let mut a = q.create_appender().unwrap();
                let big = vec![7u8; REGION as usize - 3];
                assert!(matches!(a.$append(&big), Err(MmapError::MessageTooLong)));
                assert_eq!(a.$append(&big[1..]).unwrap(), 0);
                match a.$append(b"") {
                    Err(MmapError::InvalidArgument(why)) => assert_eq!(why, "a message cannot be empty"),
                    other => panic!("expected InvalidArgument, got {other:?}"),
                }
                let r = q.create_archiver().unwrap().archive_up_to_index(1);
                assert!(matches!(r, Err(MmapError::NotArchivable)), "got {r:?}");
                match $queue::create(QueueConfig::new(base.to_str().unwrap(), "a\0b")) {
                    Err(MmapError::InvalidArgument(why)) => assert_eq!(why, "queue name contains a NUL byte"),
                    other => panic!("expected InvalidArgument, got {:?}", other.err()),
                }
            }
        }
    };
}

both_queue_types!(single, IndexedQueue, append, move_to_last, current_index, |p: &mut mmapq::IndexedPoller| {
    let mut got = -1;
    p.poll(|i, _, _| {
        got = i;
        NextMove::Advance
    })
    .map(|r| (r, got))
});
both_queue_types!(
    batch,
    IndexedBatchQueue,
    append_and_commit,
    move_to_last_existing_batch,
    current_batch_index,
    |p: &mut mmapq::batch::IndexedBatchPoller| {
        let mut got = -1;
        p.poll(|i, _| {
            got = i;
            NextMove::Advance
        })
        .map(|r| (r, got))
    }
);

#[test]
fn a_commit_that_archiving_has_passed_is_overtaken_once() {
    let base = scratch("overtaken");
    let q = IndexedQueue::create(config(&base).archivable(true)).unwrap();
    let mut a = q.create_appender().unwrap();
    let late = a.append_uncommitted(b"late").unwrap();
    for i in 0..5 {
        assert_eq!(a.append(b"message").unwrap(), i);
    }
    q.create_archiver().unwrap().archive_up_to_index(3).unwrap();
    assert!(matches!(a.commit(late), Err(MmapError::Overtaken)));
    assert!(matches!(a.commit(late), Err(MmapError::InvalidArgument(_))));
}
