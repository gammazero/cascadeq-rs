# AGENTS.md

This file provides guidance to coding agents when working with code in this repository.

# cascadeq

Fast disk-backed FIFO queue for byte vector items, ported from the Go [cascadeq](https://github.com/gammazero/cascadeq). Operates as an in-memory queue until full, and then overflows onto disk. Writes the tail half of the in-memory queue to disk only when in-memory space is full, and reads files back into the head half as items are consumed. The on-disk format is the same as the Go version's, so either can read a queue directory written by the other. Keep it that way.

## Commands

```bash
# Run all tests
cargo test

# Run a single test
cargo test --test queue basic_operation

# Run tests without debug assertions (the internal invariant checks)
cargo test --release

# Lint and format
cargo clippy --all-targets -- -D warnings
cargo fmt

# Benchmarks, optionally filtered by name
cargo bench
cargo bench -- put_only
```

## Layout

- `src/lib.rs`: crate docs and re-exports. `crossbeam_channel` is re-exported so that users can `select!` on `out()` and `empty()`.
- `src/queue.rs`: `Builder`, `Queue` (the handle), and `EventLoop` (all queue state, owned by the event loop thread).
- `src/file.rs`: file naming, reading and writing queue files, atomic file writes, and file system helpers that behave like their Go counterparts (`remove` removes empty directories like `os.Remove`; `rename_no_dir` refuses to replace a directory like `os.Rename`).
- `src/error.rs`: `Error`, which is `Clone` so that `close` can return the same result every time. An error's `Display` does not repeat its `source`; log errors with `Report`, which shows the whole chain. `Multiple` shows each error's chain, since its errors are not reachable through `source`.
- `tests/queue.rs`: behavior tests, ported from the Go tests.
- `tests/logging.rs`: tests that check log output. They run serially in their own binary, because tracing caches per call site whether any dispatcher is interested, and a call site first used while another thread creates a dispatcher can cache a stale answer.
- `tests/immutable_macos.rs`: tests that use the macOS user immutable flag to make a file removal fail.

## Design

### Dual-queue memory model

The event loop keeps two `VecDeque`s:
- **head** - the read-from queue; holds the oldest unconsumed items
- **tail** - the write-to queue; holds the newest items

The configured memory/item limits are divided in half; each half applies independently to head and tail. `Stats::max_q_bytes`/`max_q_len` reflect this per-queue half. `Builder::max_mem_items` rounds the configured value up to a power of two (minimum 32).

### Write path

New items go to head when both queues are empty and head has space. Otherwise they go to tail. When tail is full:
- If no files exist and head has room, shift items from tail into head, until head reaches its item or byte limit.
- Otherwise, flush tail to the next numbered `.dat` file asynchronously: tail is swapped with the empty `write_q` (O(1)), the file number is pushed onto `files`, and the items are sent to the writer thread, which writes them and sends them back with the result.

Only one asynchronous write runs at a time; `flush_tail` first waits for any write in progress. `EventLoop::write` is a `WriteState`: `Idle` holds the empty queue to swap with tail, and `Writing` holds the file number and byte count of the write in progress, whose items the writer thread owns. No other file is created while a write is in progress, so the file being written is always the last one in `files`. On write failure, the file number is popped from `files`, the items are put back in front of tail, and `write_err` is set. Any file already at the failed write's path is removed: it can only be a stale tail snapshot, and if file numbering resets before it is overwritten it would be replayed after reopening. The next flush then writes synchronously and returns the error to the caller if it fails again, so persistent failures cannot grow memory without bound. Clear, Stats, idle snapshots, and Close all wait for any in-progress write first.

Internal invariant checks are `debug_assert!`s, so they run in debug builds and tests.

`put_batch` enqueues all items in a single event loop visit using the same per-item logic; it stops at the first size-validation error, leaving earlier items enqueued.

### Read path

Items are consumed from the front of head. When head empties:
1. Load the next numbered file into head (then delete the file). If that file is still being written, wait for the write to finish first.
2. If no files, swap tail and head (O(1)).
3. If neither, signal `empty()` and stop sending on the output channel.

`drain` appends up to max items to a caller-provided `Vec` in one event loop visit, refilling head from files/tail as needed. The `Vec` is moved to the event loop and back, so its capacity is reused.

### File format and naming

Files are named `cq-{hexnum}.dat` (or `.dat.gz` when compression is enabled) and stored in the queue directory. Each file is a sequence of big-endian `u32` length-prefixed byte records. Files are read and written through 64 KiB buffers. `FileWriter` keeps its buffer and gzip compression state for reuse, since the compression state is several hundred KiB; the event loop and the writer thread each have one. Gzip output is a standard gzip member with the same header that Go's `gzip.Writer` writes. File number `0` is reserved for the head snapshot written on close or idle snapshot; higher-numbered files are tail overflows written sequentially. Corrupt files are renamed with a `.bad` extension rather than deleted. Queue files are written by `AtomicFile`, which writes a temp file named `{queue file name}-{random decimal}` and renames it; creating a queue removes any such temp file left by an interrupted write (`is_temp_file_name`). When loading, if a file is not found under the current gzip setting, the opposite extension is tried, so the gzip option can be toggled between runs without losing data. Clear removes every queue file in the directory under either extension.

### Single-threaded event loop

All state changes happen on the event loop thread (`EventLoop::run`), which selects over:
- the request channel (`put`, `put_batch`, `drain`, `clear`, `stats`; each request carries a `Responder` for its response)
- the output channel (`out`), while head has items
- the empty channel, while head has no items
- the writer thread's completion channel
- the snapshot ticker, if snapshots are enabled

Two `Select`s are built once: one with the out channel, used while head has items, and one with the empty channel. Both put each operation at the same index (`REQ_OP` and so on). The request channel is unbounded, since each caller waits for its response, so there is at most one queued request per calling thread. `select_spinning` polls for up to 20µs before blocking, because waking a parked thread costs many times what handling a request does. Most polls use a third `Select` with only the lock-free request and write completion channels; every `FULL_POLL_EVERY`th poll checks all operations. Polling a zero-capacity channel such as out takes the lock that a receiving thread needs, so polling it too often slows consumers, and polling it too rarely lets them park. Change these constants only with interleaved benchmark runs, which are noisy: compare `put_get`, `put_only`, `producer_consumer`, and `fill_empty`.

Responses come back on a reply channel that each calling thread keeps in a thread-local and reuses (`call`). While a request is in flight, the channel's only sender travels in the request's `Responder` and comes back with the response, so if the event loop drops a request without responding, the channel disconnects and the caller gets an error instead of waiting forever. Reusing the channel nearly halves the cost of `put`, but makes a `put` followed right away by a receive on the same thread slower (about 5µs instead of 3µs); the cause is not known.

Gzip uses flate2's zlib-rs backend, which compresses much faster than the default miniz_oxide. The dev profile optimizes zlib-rs, since the tests compress many megabytes.

Closing drops the request sender under a `RwLock` write lock. Requests hold the read lock while they wait for their response, so close waits for them. The event loop sees the channel disconnect, writes its snapshots, and returns its result through its `JoinHandle`. Dropping `Queue` closes it.

### Snapshot feature

When `Builder::snapshot_interval(d)` is set, a ticker fires every `d/2`. If `snap_count` has not advanced since the last tick (idle), the in-memory queues are written to disk inside the event loop. On close, snapshots are written synchronously (fsync) for any non-empty queue. `snap_count` is incremented on every put or read so that a busy queue is never snapshotted mid-operation. A tail snapshot is written at the next file number; stale tail snapshots are cleaned up when the file numbering resets after the last overflow file is consumed. If that removal (or the removal after a failed overflow write) fails, nothing targets that file number again once numbering resets, so on close, after writing snapshots, every queue file whose number is not file `0`, the next file number, or in `files` is removed (`remove_unused_files`); a failure is returned from `close`.
