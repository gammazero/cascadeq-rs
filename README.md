# cascadeq

[![License](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

`cascadeq` (cascade-queue) is a persistent, disk-backed FIFO queue for byte vector items. It runs entirely in memory under normal load and spills to disk only when the configured memory limits are reached, making it fast when the queue is shallow and able to grow to any depth, limited only by disk space. Data in the queue is persisted to disk when the queue is closed and is available for reading when the queue is opened again.

This is a Rust port of the Go [cascadeq](https://github.com/gammazero/cascadeq). It uses the same file format, so either implementation can read a queue directory written by the other.

## Features

- **Memory-first**: items stay in memory until configurable byte or item-count limits are hit
- **Disk overflow**: the tail queue is written to sequentially numbered `.dat` files; files are reloaded into the head queue as items are consumed
- **Persisted**: in-memory state is persisted on `close` or drop; existing files are picked up automatically on restart
- **Optional compression**: `.gzip(true)` compresses queue files
- **Idle snapshots**: `.snapshot_interval(d)` periodically persists in-memory data when the queue is idle, to increase crash safety with minimal throughput cost
- **Channel-based API**: consume items from `q.out()`, a [crossbeam](https://docs.rs/crossbeam-channel) channel, in a `select!`
- **Batch I/O**: `put_batch` enqueues many items in one round-trip; `drain` dequeues up to N items in one round-trip

## Installation

```toml
[dependencies]
cascadeq = "0.1"
```

## Usage

```rust
use cascadeq::crossbeam_channel::select;
use cascadeq::Queue;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let q = Queue::new("/tmp/myqueue")?;

    // Write items.
    for i in 0..5 {
        q.put(format!("item-{i}"))?;
    }

    // Read items until the queue is empty.
    loop {
        select! {
            recv(q.out()) -> item => println!("{}", String::from_utf8_lossy(&item?)),
            recv(q.empty()) -> _ => break,
        }
    }

    q.close()?;
    Ok(())
}
```

**Batch I/O**: enqueue or dequeue multiple items in a single round-trip:

```rust
// Enqueue a batch.
q.put_batch(["a", "b", "c"])?;

// Drain up to 64 items at once. Items are appended to the vector, and
// draining into the same vector again reuses its capacity.
let mut items = Vec::new();
let n = q.drain(&mut items, 64)?;
for item in &items[..n] {
    println!("{}", String::from_utf8_lossy(item));
}
```

**Sharing**: all methods take `&self`, so a queue can be shared between threads in an `Arc`.

### Options

Options are set with `Queue::builder(dir)`, then `.build()`:

| Option | Default | Description |
|--------|---------|-------------|
| `max_memory(n)` | 1 MiB | Maximum bytes held across both in-memory queues |
| `max_mem_items(n)` | 4096 | Maximum item count held across both in-memory queues, rounded up to a power of two (minimum 32) |
| `max_item_size(n)` | 64 KiB | Reject items larger than this |
| `min_item_size(n)` | 0 | Reject items smaller than this |
| `gzip(true)` | disabled | Compress queue files with gzip |
| `snapshot_interval(d)` | disabled | Write in-memory state to disk after this much idle time |
| `logger(dispatch)` | default `tracing` dispatcher | Log to this [`tracing`](https://docs.rs/tracing) dispatcher |

`build` returns `Error::InvalidConfig` if `max_memory`, `max_mem_items`, `max_item_size`, or `snapshot_interval` is zero, or if the options are otherwise inconsistent.

```rust
use std::time::Duration;

let q = cascadeq::Queue::builder("/var/data/queues/myqueue")
    .max_memory(64 * 1024)
    .max_mem_items(128)
    .max_item_size(4 * 1024)
    .gzip(true)
    .snapshot_interval(Duration::from_secs(10))
    .build()?;
```

### Logging

The queue logs errors that it recovers from, such as an overflow write that fails and is retried, or a corrupt file that is renamed. It logs through [`tracing`](https://docs.rs/tracing), in a `cascadeq` span with the queue's name. By default it logs to the default dispatcher of the thread that creates the queue, which is the global default unless a scoped one is set; `logger(dispatch)` sets the dispatcher explicitly.

## Durability

cascadeq uses the disk to buffer items that do not fit in memory, not to make them durable. `put` returns once an item is in memory, overflow files are not synced to storage, and an item is gone from the queue as soon as it is received from `out` or `drain`; there is no acknowledgement or redelivery. If items must survive a crash, use a durable message log instead.

- **Clean close**: nothing is lost and nothing is duplicated. Closing the queue, with `close` or by dropping it, before the process exits preserves every item still in the queue: the items in memory are written to disk, joining the overflow files already there, and the reopened queue returns all of them in their original order. The files that closing writes are synced to storage, along with the directory that holds them. Overflow files written earlier are not synced again; the operating system writes them out even after the process exits, so only a power loss or OS crash soon after closing could affect them.
- **Process crash** (killed, abort, out of memory): items in memory are lost, including unread items from an overflow file that was already loaded, since a file is deleted when it is loaded. Overflow files already written survive, because the operating system still writes them out. With `snapshot_interval`, the last idle snapshot recovers what was in memory then, but any of those items read after the snapshot are delivered again.
- **Power loss or OS crash**: as for a process crash, and in addition, files written in the last several seconds may be missing, or empty or truncated. Damaged files are renamed with a `.bad` extension and their items are lost.

After a crash, items can be delivered more than once: a stale snapshot replays items read after it was written, and because deleting a file is not synced, after a power loss a file whose items were already read can come back and be read again. If duplicates matter, give items IDs and deduplicate in the consumer.

## Design

### Dual-queue memory model

The queue maintains two in-memory deques at all times:

- **head queue**: the read-from queue; holds the oldest unconsumed items
- **tail queue**: the write-to queue; holds the newest items

The configured memory and item limits are divided equally between the head and tail queues. `Stats::max_q_bytes` and `Stats::max_q_len` reflect this per-queue half.

### Write path

New items go to the head queue when both queues are empty and the head queue has space. Otherwise they go to the tail queue. When the tail queue is full:

- If no overflow files exist and the head queue has room, shift items from the tail queue into the head queue.
- Otherwise, hand the tail queue off to a writer thread that writes it to the next numbered `.dat` file, and continue with an empty tail queue.

Overflow writes are asynchronous, and only one runs at a time: a flush first waits for any write already in progress. While a write runs, its items are held in memory in addition to the head and tail queues, so peak memory use can reach 1.5x the configured limits. If a write fails, the error is logged and its items are returned to the front of the tail queue, so no data is lost. The next flush then retries the write synchronously, and if it fails again `put`/`put_batch` returns the error and the item is not enqueued.

### Read path

Items are consumed from the front of the head queue. When the head queue empties:

1. Load the next numbered file into the head queue, then delete the file. If that file is still being written, wait for the write to finish first.
2. If no files exist, swap the tail and head queues (O(1)).
3. If neither, signal `empty()` and stop sending on the output channel.

### File format and naming

Files are stored in the directory passed to `Queue::new` and named `cq-{hexnum}.dat` (or `.dat.gz` when compression is enabled). Each file is a sequence of big-endian `u32` length-prefixed byte records, read and written through 64 KiB buffers. File number `0` is reserved for the head queue snapshot written on close or on an idle snapshot tick; higher numbers are tail queue overflow files written in sequence. Corrupt files are renamed with a `.bad` extension rather than deleted. Each file is written to a temp file, named after the file followed by `-` and a random number, and then renamed; temp files left in the directory by a write that was interrupted, such as by the process being killed, are removed when the queue is created. The gzip option can be toggled between runs without losing data: when loading, if a file is not found under the current setting, the opposite extension is tried, and `clear` removes every queue file under either extension. On close, any queue file left behind because its removal failed earlier is removed, so it is not replayed after reopening.

### Single-threaded event loop

All state changes happen on one event loop thread, which waits on: the request channel (`put`, `put_batch`, `drain`, `clear`, `stats`), the output channel (`out`), the empty signal channel, the overflow writer's completion channel, and an optional snapshot ticker. Each request carries its own response channel. Closing the queue drops the request channel's sender, which tells the event loop to write its snapshots and exit. A `RwLock` only gates requests from racing with `close`. No other synchronization is needed.

After handling an operation, the event loop polls for the next one for up to 20µs before it blocks. Waking a blocked thread takes several microseconds, which is many times the cost of handling a request, so polling briefly lets a busy caller's requests be handled without a thread wake-up for each. Most polls check only the lock-free request channel; the output and empty channels are polled less often, because polling a zero-capacity channel takes the lock that a receiving thread needs. Each calling thread reuses one channel for the responses to its requests, instead of allocating one per request.

### Snapshot feature

When `snapshot_interval` is set, a ticker fires at half the configured interval. If no items have been written or read since the previous tick (idle), the in-memory queues are written to disk. On close, a synchronous snapshot is always written for any non-empty queue.

## Differences from the Go version

- Options are set with a `Builder` instead of functional options, and logging uses `tracing` instead of `slog`.
- Items are `Vec<u8>`. Rust has no nil slice, so every item, including an empty one, is enqueued.
- `drain` appends to a `Vec` and takes the maximum number of items to remove, instead of filling a slice.
- `drain` and `stats` return `Error::Closed` on a closed queue, instead of returning nothing.
- The directory path is used as given. It is not cleaned, and a leading `~` is not expanded to the home directory.
- Zero for a size, count, or interval option is an error, instead of being ignored.
- Dropping a queue closes it. After closing, the `out`, `empty`, and `done` channels are disconnected, so a `select!` on them returns instead of blocking.
- Internal invariant checks use `debug_assert!`, so they run in debug builds, instead of needing a build tag.

## Benchmarks

`cargo bench` runs benchmarks matching the Go ones. On an Apple M1 Max, compared with the Go version on the same machine (medians of five runs, alternating between the two):

| Benchmark | Go | Rust |
|-----------|----|------|
| `put`, 64-byte items, overflowing to disk | 634ns | 342ns |
| `put`, 16 KiB items, gzip | 35µs | 20µs |
| `put` with a concurrent consumer, 256-byte items | 747ns | 901ns |
| `put_batch` of 100 1 KiB items | 166µs | 55µs |
| `put_batch` of 100 1 KiB items, gzip | 191µs | 91µs |
| `drain` of 256 items, from disk | 576µs | 536µs |
| `drain` of 1 item | 2.8µs | 3.6µs |
| Fill with 2048 items, then empty | 4.1ms | 8.0ms |

Writes, batches, and compression are faster than Go: gzip uses the zlib-rs backend of flate2. Receiving items one at a time from `out` is slower: each receive hands an item from the event loop thread to the consumer thread, and waking an OS thread costs microseconds, while Go's goroutine handoffs cost much less. A `put` followed right away by a receive on the same thread takes about 5µs.
