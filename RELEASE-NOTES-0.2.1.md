# mmapq-rs 0.2.1 release notes

**The C library's notes (`doc/RELEASE-NOTES-0.2.1.md` in the mmapq
repository, installed with the C library under `share/doc/mmapq/`) are
authoritative for the error-code corrections, the fixes and the queue
format, which is unchanged: 0.2.0 and 0.2.1 open each other's queues.**
This file carries only the binding-specific entries. No public item was
removed, no signature changed and no `MmapError` variant was added; the
crate is a compatible update of 0.2.0.

## Changed results (Rust)

These calls return a different `MmapError` variant where 0.2.0 returned
a misleading one. Code that matches `MapTimedOut` as "retry" should
read them:

- A missing base directory is `FileNotFound`; a permission, path or
  filesystem error on a queue file is `Eio`. Neither is `MapTimedOut`.
- An appender that cannot create, open or map the next header or
  payload file gets `Eio` at once instead of `MapTimedOut` after the
  mapping timeout; the same call succeeds once the cause is fixed.
- A payload file missing under a committed message on the
  single-message lane is `Corrupt`, as on the batch lane (was
  `MapTimedOut`).
- A poller or reader that reaches a header or payload file it cannot
  read gets `Eio` at once, instead of `Ok(EndOfStream)` for a header file
  or `Corrupt` for a payload file, and carries on once the file is
  readable. `last_index` is -1 when it cannot read a header file.
- An appender whose rejoin meets a payload file it cannot read gets
  `Eio`, not `Corrupt`.
- Both archivers' `archive_up_to_index` returned `InvalidArgument` when
  the queue could not be opened; they now return the open's error, as
  `archivable()` does: `FileNotFound` before the queue exists,
  `NotReady`, `MapTimedOut` or `OutOfMemory` (retry on the same
  archiver), or a terminal error such as `SchemaMismatch`.
  `InvalidArgument` stays for an index outside `[0, 2^56 - 1]` and for a
  queue created non-archivable. During archiving, an appender meta that
  cannot be opened is that open's error (for example `Eio`), not
  `Corrupt`.

## Fixed (Rust)

- `QueueConfig::start_index` on an existing queue no longer makes the
  next append land past empty slots that pollers and `last_index` never
  reach (the C notes, "Fixed").
- The latency examples encode their header little-endian, so the Rust,
  C and Python benchmarks produce the same bytes.

## Documentation (Rust)

- `uncommitted_iter`, `join_completed_open_batch` and the README state
  the framing-only crash contract: validate each uncommitted record
  before committing it. `join_completed_open_batch` stages the batch; a
  rejoin never commits.
- The README lists what `poll` returns and says the restart walk is the
  application's. The `archive_up_to_index` docs say when it returns
  `InvalidArgument`.

## Performance (Rust)

Round-trip latency against 0.2.0, same machine and session
(2026-12-02): isolated cores 5/7/9, 20 M iterations of 64 B, p50 in ns,
the median of 6 runs, 0.2.0 → 0.2.1:

| | internal | external, async | external, sync |
|:--|--:|--:|--:|
| single-message | 280 → 271 | 289 → 285 | 263 → 259 |
| batch | 283 → 284 | 285 → 286 | 269 → 268 |

A second session alternating the two versions gave the same picture.
The single-message gain is the C library's shorter poll
(the C notes, "Performance"): the Rust single poll is 189 → 168
instructions, and every other Rust hot path is unchanged.

0.2.0's notes left a 7 ns single-message gap to 0.1.0 unexplained for
client and server in one process (internal mode). No extra work per
message was found: the difference followed code layout (with every
function 64-byte aligned the versions were within 1–2 ns). 0.2.1 is
9 ns faster than 0.2.0 in that mode.

## Hardening (Rust)

- CI runs clippy with `undocumented_unsafe_blocks`,
  `missing_safety_doc` and `unsafe_op_in_unsafe_fn` denied: every unsafe
  block, impl and function carries its justification.
  `doc/unsafe-audit.md` is reconciled with the source, including the
  uncommitted-message iterators and the archiver sites added in 0.2.0.

## Platforms (Rust)

- The tests and the package check run on Linux ARM64 in CI as well as
  x86-64.
