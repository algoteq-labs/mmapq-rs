//! Run with cargo run --example restart. Only the child writes to these
//! private queues. Never release an ID on a timer or a missed heartbeat.
use mmapq::admin::{release_dead_appender_id, Release};
use mmapq::{IndexedBatchQueue, IndexedQueue, QueueConfig, Runtime};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Command, Stdio};

const LANE: u8 = 7;
// A tiny source of truth. In a service these bytes come from the input log.
const RECORDS: [&[u8]; 3] = [b"0:open", b"1:trade", b"2:close"];
const GROUP: [&[u8]; 2] = [b"1:debit", b"1:credit"];

fn queues(dir: &str, rt: &Runtime) -> (IndexedQueue, IndexedBatchQueue) {
    let single = QueueConfig::new(dir, "single").write_runtime(rt).read_runtime(rt);
    let batch = QueueConfig::new(dir, "batch").write_runtime(rt).read_runtime(rt);
    (IndexedQueue::create(single).unwrap(), IndexedBatchQueue::create(batch).unwrap())
}

fn producer(dir: &str) {
    let rt = Runtime::region_mapper().unwrap();
    let (single, batch) = queues(dir, &rt);
    let mut a = single.create_appender_with_id(LANE).unwrap();
    a.append(RECORDS[0]).unwrap();
    a.append_uncommitted(RECORDS[2]).unwrap();
    a.append_uncommitted(RECORDS[1]).unwrap();

    let mut b = batch.create_appender_with_id(LANE).unwrap();
    let mut first = b.start_batch().unwrap();
    first.append(b"0:opening").unwrap();
    first.commit().unwrap();
    let mut partial = b.start_batch().unwrap();
    partial.append(GROUP[0]).unwrap();
    println!("READY");
    std::io::stdout().flush().unwrap();
    std::thread::sleep(std::time::Duration::from_secs(30));
}

fn recover(dir: &str) {
    // The parent has reaped the sole writer and no supervisor can restart it.
    for name in ["single", "batch"] {
        assert_eq!(release_dead_appender_id(dir, name, LANE).unwrap(), Release::Released);
    }
    let rt = Runtime::region_mapper().unwrap();
    let (single, batch) = queues(dir, &rt);
    let mut a = single.create_appender_with_id(LANE).unwrap();
    let mut r = single.create_reader().unwrap();
    // Known prefix in a one-lane, non-archivable queue. Abort on ambiguity.
    assert_eq!(r.last_index().unwrap(), 0);
    assert_eq!(r.read(0).unwrap().available().unwrap().data(), RECORDS[0]);
    let mut pending = Vec::new();
    {
        let mut walk = a.uncommitted_iter().unwrap();
        while let Some((off, data)) = walk.next().unwrap() {
            pending.push((off, data.to_vec()));
        }
    }
    // Match every byte and publish in input order, never physical order.
    for (i, &expected) in RECORDS.iter().enumerate().skip(1) {
        let (off, _) = pending.iter().find(|(_, data)| data == expected)
            .expect("gap or invalid payload, stop and recover from the source");
        assert_eq!(a.commit(*off).unwrap(), i as i64);
        assert_eq!(r.read(i as i64).unwrap().available().unwrap().data(), expected);
    }
    assert_eq!(r.last_index().unwrap(), 2);

    let mut b = batch.create_appender_with_id(LANE).unwrap();
    let staged = b.join_completed_open_batch().expect("expected the interrupted group");
    // Read-once offset. Persist before resuming. Always validate older stages too.
    let mut journal = std::fs::File::create(Path::new(dir).join("interrupted")).unwrap();
    writeln!(journal, "{staged}").unwrap();
    journal.sync_all().unwrap();
    let mut br = batch.create_reader().unwrap();
    assert_eq!(br.last_index().unwrap(), 0);
    {
        let mut opening = br.read(0).unwrap().available().unwrap();
        let mut messages = opening.iter();
        assert_eq!(messages.next().unwrap().unwrap().0, b"0:opening");
        assert!(messages.next().unwrap().is_none());
    }
    let mut seen = false;
    let mut complete = None;
    {
        let mut walk = b.uncommitted_batches().unwrap();
        while let Some((off, mut messages)) = walk.next().unwrap() {
            let mut actual = Vec::new();
            while let Some((bytes, _)) = messages.next().unwrap() {
                actual.push(bytes.to_vec());
            }
            seen |= off == staged;
            if actual == GROUP {
                complete = Some(off);
            }
        }
    }
    assert!(seen);
    // A skipped stage may reappear. Never publish the debit on its own.
    let index = if let Some(off) = complete {
        b.commit_batch(off).unwrap()
    } else {
        let mut w = b.start_batch().unwrap();
        for data in GROUP {
            w.append(data).unwrap();
        }
        w.commit().unwrap()
    };
    assert_eq!(index, 1);
    assert_eq!(br.last_index().unwrap(), 1);
    let mut result = br.read(index).unwrap().available().unwrap();
    let mut messages = result.iter();
    for expected in GROUP {
        assert_eq!(messages.next().unwrap().unwrap().0, expected);
    }
    assert!(messages.next().unwrap().is_none());
}

fn main() {
    if let Ok(dir) = std::env::var("MMAPQ_RESTART_CHILD_DIR") {
        producer(&dir);
        return;
    }
    let tmp = Command::new("mktemp").arg("-d").output().unwrap();
    assert!(tmp.status.success());
    let path = String::from_utf8(tmp.stdout).unwrap();
    let dir = path.strip_suffix('\n').unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .env("MMAPQ_RESTART_CHILD_DIR", dir).stdout(Stdio::piped()).spawn().unwrap();
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap()).read_line(&mut line).unwrap();
    assert_eq!(line.trim(), "READY");
    child.kill().unwrap();
    assert_eq!(child.wait().unwrap().signal(), Some(libc::SIGKILL));
    recover(dir);
    std::fs::remove_dir_all(dir).unwrap();
    println!("PASS restart: ordered records and complete group");
}
