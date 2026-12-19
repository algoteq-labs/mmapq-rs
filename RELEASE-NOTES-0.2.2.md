# mmapq-rs 0.2.2 release notes

**Do not run an older mmapq and 0.2.2 against the same live queue.**
Stop all processes using the queue, upgrade every application that
embeds mmapq, then restart. A stopped 0.2.1 queue needs no migration.

Every earlier release has a file-growth race. Two appenders growing
the same file concurrently could shrink it, causing SIGBUS or silent
loss of committed messages. Later appends could reuse the lost indices.
Version 0.2.2 locks the file and rechecks its length before extending
it. An older writer bypasses that lock. The fix cannot recover lost
messages. Check application sequence numbers against an independent
source if available, even when queue indices show no gaps.

The C repository's `doc/RELEASE-NOTES-0.2.2.md` describes the race,
archive permissions and performance measurements in detail.

## Writer recovery in Rust

The new `mmapq::admin` module exposes the operations behind `mmapq-ids`.
Use `inspect_appender_ids` to inspect the queue's 256 writer IDs.
A clean close frees the ID. A crash leaves it claimed. Inspection
cannot establish that a process has died.

Before calling `release_dead_appender_id`, confirm that the owner is dead
and block restarts. Releasing a live writer's ID can corrupt its lane.
The call returns `Release::Released` or `Release::AlreadyFree` on success.
On error check `bit_cleared()` before deciding whether to retry.

Run `cargo run --example restart` from the repository. The example waits
for the producer to die, rejoins its lane and checks staged records
against the original input. It also shows how to replace an incomplete
batch. Rejoining alone never publishes staged data.

## Archive and reader behaviour

- A metadata I/O error no longer permanently disables the handle.
  Correct the cause before retrying.
- Forward archiving and the scans for `archivable_files` and `reclaim_files`
  use a fixed tail bound. A failed directory read returns `MmapError::Eio`
  instead of an incomplete listing. Successful reclamation returns a count.
  Listing matches queue file names without checking each target, so a
  dangling symbolic link with a queue file name is listed. A queue path
  longer than 4095 bytes also returns `MmapError::Eio`; before, it could
  read as an empty queue.
- After full archiving, a fresh reader can report `last_index() == -1`
  while an existing reader still remembers the previous tail.
  Discovery failure can also produce `-1`. The Rust wrapper does
  not expose the C reader's `last_error` accessor. Even with
  `start_index()`, a return value of `-1` alone cannot distinguish
  a failed lookup from an empty live range.

## Round-trip latency

On 18 December 2026, Rust candidate `7664465` with C `8e5736c` measured
the following two-process round trips with asynchronous mapping on an
Intel Core i7-11800H running Linux. Each value is the median of six
runs with 64-byte messages and 20 million measured iterations per run.

| Rust queue | 0.2.1 P50 (ns) | 0.2.2 candidate P50 (ns) | Candidate P99 (ns) |
|---|---:|---:|---:|
| Single | 271 | 271 | 372.5 |
| Batch | 272 | 273 | 424.5 |

The largest P50 increase across the six Rust configurations was 1.5 ns
for batch with external synchronous mapping. Both latency scripts now
pass `BENCH_DIR` to the client as well as the server.
