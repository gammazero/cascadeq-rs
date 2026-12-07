//! `cascadeq` implements a persistent, disk-backed FIFO queue for byte vector
//! items. It operates primarily in memory and spills to disk only when the
//! configured memory limits are reached, making it efficient for workloads
//! that fit in memory while remaining able to grow to any depth, limited only
//! by disk space.
//!
//! # Memory model
//!
//! The queue maintains two in-memory deques at all times:
//!   - head queue: the read-from queue, holding the oldest unconsumed items
//!   - tail queue: the write-to queue, holding the newest items
//!
//! The configured memory and item limits are divided equally between the
//! head and tail queues. When the tail queue is full, its contents are
//! written to a numbered `.dat` file on disk, unless the head queue has room
//! to absorb them directly. Items are read back by loading the next numbered
//! file into the head queue. When no files remain, the tail and head queues
//! are swapped in O(1).
//!
//! Overflow files are written asynchronously, one at a time, so
//! [`Queue::put`] does not wait for disk I/O unless a previous write is still
//! in progress. Reading a file that is still being written waits for the
//! write to finish. While a write is in progress its items are held in
//! memory, so peak memory use can reach 1.5 times the configured limits.
//!
//! # Usage
//!
//! Create a [`Queue`] with [`Queue::new`] or [`Queue::builder`], write items
//! with [`Queue::put`] or [`Queue::put_batch`], and consume them from the
//! channel returned by [`Queue::out`] or by calling [`Queue::drain`]:
//!
//! ```
//! use crossbeam_channel::select;
//!
//! # let tmp = tempfile::tempdir()?;
//! # let dir = tmp.path().join("myqueue");
//! let q = cascadeq::Queue::new(&dir)?;
//!
//! for i in 0..3 {
//!     q.put(format!("item-{i}"))?;
//! }
//!
//! // Read items until the queue is empty.
//! loop {
//!     select! {
//!         recv(q.out()) -> item => println!("{}", String::from_utf8_lossy(&item?)),
//!         recv(q.empty()) -> _ => break,
//!     }
//! }
//!
//! // Batch I/O: one round-trip to enqueue or dequeue many items.
//! q.put_batch(["alpha", "beta", "gamma"])?;
//! let mut items = Vec::new();
//! assert_eq!(q.drain(&mut items, 64)?, 3);
//! assert_eq!(items, [b"alpha".to_vec(), b"beta".to_vec(), b"gamma".to_vec()]);
//!
//! q.close()?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! # Options
//!
//! Behavior is configured with [`Builder`]:
//!   - [`max_memory`](Builder::max_memory): cap total in-memory bytes
//!     (default 1 MiB)
//!   - [`max_mem_items`](Builder::max_mem_items): cap total in-memory item
//!     count (default 4096)
//!   - [`max_item_size`](Builder::max_item_size): reject items above this
//!     byte size (default 64 KiB)
//!   - [`min_item_size`](Builder::min_item_size): reject items below this
//!     byte size (default 0)
//!   - [`gzip`](Builder::gzip): enable gzip compression of queue files
//!   - [`snapshot_interval`](Builder::snapshot_interval): periodically
//!     persist in-memory state when idle
//!   - [`logger`](Builder::logger): log to a specific [`tracing`]
//!     dispatcher
//!
//! # Persistence and file format
//!
//! Queue files are written to the directory given to [`Queue::new`] and named
//! `cq-{hexnum}.dat` (or `.dat.gz` when compression is enabled). Each file is
//! a sequence of big-endian `u32` length-prefixed byte records. File number 0
//! is reserved for the head queue snapshot written on close or idle snapshot;
//! higher numbers are sequential tail queue overflow files. On restart, the
//! queue re-discovers these files and resumes from where it left off. Corrupt
//! files are renamed with a `.bad` extension rather than deleted. The format
//! is the same as that of the Go implementation of cascadeq, so either one
//! can read a queue directory written by the other.
//!
//! The disk buffers items that do not fit in memory; it does not make them
//! durable. Items in memory are lost if the process crashes. Calling
//! [`Queue::close`], or dropping the queue, writes them to disk.
//!
//! # Concurrency
//!
//! All state changes happen on a single event loop thread, and overflow
//! files are written on a second thread. All [`Queue`] methods take `&self`
//! and are safe to call from multiple threads at once. [`Queue::close`] is
//! idempotent.

#![warn(missing_docs)]

mod error;
mod file;
mod queue;

pub use crossbeam_channel;
pub use error::{Error, Result};
pub use file::BAD_FILE_EXT;
pub use queue::{
    Builder, DEFAULT_MAX_ITEM_SIZE, DEFAULT_MAX_MEM_ITEMS, DEFAULT_MAX_MEMORY, Queue, Stats,
};
