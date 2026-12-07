use std::cell::Cell;
use std::collections::{HashSet, VecDeque};
use std::fs;
use std::io::ErrorKind;
use std::mem;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::{Receiver, Select, SelectedOperation, Sender, bounded, tick, unbounded};
use tracing::{Dispatch, debug, error, info};

use crate::error::{Error, Report, Result};
use crate::file::{self, FileWriter, ReadError};

/// Default maximum number of bytes held in memory.
pub const DEFAULT_MAX_MEMORY: usize = 1024 * 1024;
/// Default maximum number of items held in memory.
pub const DEFAULT_MAX_MEM_ITEMS: usize = 4096;
/// Default maximum size of a single item.
pub const DEFAULT_MAX_ITEM_SIZE: usize = 65536;

/// Largest item size that the length prefix of a record can hold, matching
/// the limit of the Go implementation.
const MAX_ITEM_SIZE_LIMIT: usize = i32::MAX as usize;

/// Information about the internal state of a [`Queue`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Stats {
    /// Maximum bytes held by each of the head and tail queues.
    pub max_q_bytes: usize,
    /// Maximum items held by each of the head and tail queues.
    pub max_q_len: usize,
    /// Bytes in the head (read-from) queue.
    pub head_q_bytes: usize,
    /// Items in the head (read-from) queue.
    pub head_q_len: usize,
    /// Bytes in the tail (write-to) queue.
    pub tail_q_bytes: usize,
    /// Items in the tail (write-to) queue.
    pub tail_q_len: usize,
    /// Names of the overflow files, in the order they will be read.
    pub files: Vec<String>,
}

/// Configures and creates a [`Queue`].
///
/// ```no_run
/// use std::time::Duration;
///
/// let q = cascadeq::Queue::builder("/var/data/queues/myqueue")
///     .max_memory(64 * 1024)
///     .max_mem_items(128)
///     .gzip(true)
///     .snapshot_interval(Duration::from_secs(10))
///     .build()?;
/// # Ok::<(), cascadeq::Error>(())
/// ```
#[derive(Debug, Clone)]
#[must_use = "a Builder does nothing until build is called"]
pub struct Builder {
    dir: PathBuf,
    max_mem_bytes: usize,
    max_mem_items: usize,
    max_item_size: usize,
    min_item_size: usize,
    snap_interval: Option<Duration>,
    gzip: bool,
    dispatch: Option<Dispatch>,
}

impl Builder {
    fn new(dir: impl Into<PathBuf>) -> Self {
        Builder {
            dir: dir.into(),
            max_mem_bytes: DEFAULT_MAX_MEMORY,
            max_mem_items: DEFAULT_MAX_MEM_ITEMS,
            max_item_size: DEFAULT_MAX_ITEM_SIZE,
            min_item_size: 0,
            snap_interval: None,
            gzip: false,
            dispatch: None,
        }
    }

    /// Enables, if passed true, gzip compression of queue files. The setting
    /// can be changed between runs without losing data.
    pub fn gzip(mut self, enable: bool) -> Self {
        self.gzip = enable;
        self
    }

    /// Sets the [`tracing`] dispatcher that the queue logs to. By default the
    /// queue logs to the default dispatcher of the thread that creates it, or
    /// to the global default.
    pub fn logger(mut self, dispatch: Dispatch) -> Self {
        self.dispatch = Some(dispatch);
        self
    }

    /// Sets the maximum amount of memory used by all items in the queue
    /// before items are written to disk. It must not be zero.
    pub fn max_memory(mut self, max_bytes: usize) -> Self {
        self.max_mem_bytes = max_bytes;
        self
    }

    /// Sets the maximum number of items that the queue keeps in memory before
    /// items are written to disk. It must not be zero. The value is rounded
    /// up to the next power of two, so the effective limit may be larger than
    /// requested. The effective limit is never less than 32.
    pub fn max_mem_items(mut self, max_items: usize) -> Self {
        self.max_mem_items = max_items;
        self
    }

    /// Sets the maximum allowed size of a single item. It must be between 1
    /// and `i32::MAX`.
    pub fn max_item_size(mut self, max_size: usize) -> Self {
        self.max_item_size = max_size;
        self
    }

    /// Sets the minimum allowed size of a single item. It must not be more
    /// than the maximum item size.
    pub fn min_item_size(mut self, min_size: usize) -> Self {
        self.min_item_size = min_size;
        self
    }

    /// Enables snapshots and sets the amount of time that the queue must be
    /// idle before saving a snapshot of the items stored in memory. The
    /// queue must be idle for at least half of the specified time and at
    /// most the entire specified time. It must not be zero. Idle snapshots
    /// are disabled by default.
    pub fn snapshot_interval(mut self, d: Duration) -> Self {
        self.snap_interval = Some(d);
        self
    }

    /// Checks that the options are consistent.
    fn validate(&self) -> Result<()> {
        let invalid = |msg: &str| Err(Error::InvalidConfig(msg.to_owned()));
        if self.max_mem_bytes == 0 {
            return invalid("max memory size must not be zero");
        }
        if self.max_mem_items == 0 {
            return invalid("max in-memory items must not be zero");
        }
        if self.max_item_size == 0 || self.max_item_size > MAX_ITEM_SIZE_LIMIT {
            return Err(Error::InvalidConfig(format!(
                "max item size must be between 1 and {MAX_ITEM_SIZE_LIMIT}"
            )));
        }
        if self.max_item_size < self.min_item_size {
            return invalid("minimum item size must be less than maximum");
        }
        if self.min_item_size > 0 && self.max_mem_bytes / 2 < self.min_item_size {
            return Err(Error::InvalidConfig(format!(
                "max memory size ({} bytes) is too small for minimum item size ({} bytes)",
                self.max_mem_bytes, self.min_item_size
            )));
        }
        if self.snap_interval.is_some_and(|d| d.is_zero()) {
            return invalid("snapshot interval must not be zero");
        }
        Ok(())
    }

    /// Creates the queue. Queue files already in the directory are picked up,
    /// so that the queue resumes where it left off.
    ///
    /// # Errors
    ///
    /// Returns an error if the options are invalid, if the directory cannot
    /// be created or written to, or if it holds a directory with the name of
    /// a queue file.
    pub fn build(self) -> Result<Queue> {
        if self.dir.as_os_str().is_empty() {
            return Err(Error::DirNotSpecified);
        }
        self.validate()?;
        let dir = self.dir;
        file::dir_writable(&dir)?;

        let name = dir.file_name().map_or_else(
            || dir.to_string_lossy().into_owned(),
            |n| n.to_string_lossy().into_owned(),
        );
        let dispatch = self
            .dispatch
            .unwrap_or_else(|| tracing::dispatcher::get_default(Dispatch::clone));

        let files = tracing::dispatcher::with_default(&dispatch, || {
            let _span = tracing::error_span!("cascadeq", name = %name).entered();
            debug!(
                gzip = self.gzip,
                snapshots = self.snap_interval.is_some(),
                "starting"
            );
            read_queue_dir(&dir)
        })?;

        // Each caller waits for the response to its request, so there is at
        // most one request queued for each calling thread. Not waiting for the
        // event loop to receive a request saves a thread handoff per call.
        let (req_tx, req_rx) = unbounded();
        let (out_tx, out_rx) = bounded(0);
        let (empty_tx, empty_rx) = bounded(0);
        let (done_tx, done_rx) = bounded::<()>(0);

        // Halve the snapshot interval, so that the queue is idle for at
        // least half of it and at most all of it before a snapshot.
        let snap_interval = self
            .snap_interval
            .map(|d| (d / 2).max(Duration::from_millis(1)));
        let max_mem_items = self
            .max_mem_items
            .checked_next_power_of_two()
            .unwrap_or(1 << (usize::BITS - 1))
            .max(32);
        let max_items = max_mem_items >> 1;
        let event_loop = EventLoop {
            dir: dir.clone(),
            gzip: self.gzip,
            min_item_size: self.min_item_size,
            max_item_size: self.max_item_size,
            max_bytes: self.max_mem_bytes >> 1,
            max_items,
            snapshots: snap_interval.is_some(),
            files,
            head: VecDeque::with_capacity(max_items),
            head_bytes: 0,
            tail: VecDeque::with_capacity(max_items),
            tail_bytes: 0,
            write: WriteState::Idle(VecDeque::with_capacity(max_items)),
            write_err: None,
            writer: FileWriter::new(),
            snap_count: 0,
            prev_snap_count: 0,
        };
        let channels = Channels {
            req_rx,
            out_tx,
            empty_tx,
            snap_interval,
        };

        let thread_name = format!("cascadeq-{name}");
        let span_name = name.clone();
        let handle = thread::Builder::new()
            .name(thread_name)
            .spawn(move || {
                let result = tracing::dispatcher::with_default(&dispatch, || {
                    let _span = tracing::error_span!("cascadeq", name = %span_name).entered();
                    event_loop.run(&channels)
                });
                // Disconnecting done tells every waiter that the queue is
                // closed. The result is returned from Queue::close.
                drop(done_tx);
                result
            })
            .map_err(|err| Error::io("spawn thread for", &dir, err))?;

        Ok(Queue {
            dir,
            name,
            min_item_size: self.min_item_size,
            max_item_size: self.max_item_size,
            requests: RwLock::new(Some(req_tx)),
            out_rx,
            empty_rx,
            done_rx,
            close_state: Mutex::new(CloseState::Running(handle)),
        })
    }
}

/// A persistent, disk-backed FIFO queue of byte vector items.
///
/// The queue holds items in memory until its memory limits are reached, and
/// then writes the newest items to overflow files on disk, reading them back
/// as items are consumed. Items in memory are written to disk when the queue
/// is closed, and are read again when a queue is created in the same
/// directory.
///
/// Items are written with [`put`](Queue::put) or
/// [`put_batch`](Queue::put_batch), and read from the channel returned by
/// [`out`](Queue::out) or with [`drain`](Queue::drain). All methods take
/// `&self`, and a queue can be shared between threads, such as in an
/// [`Arc`](std::sync::Arc).
///
/// Dropping the queue closes it.
pub struct Queue {
    dir: PathBuf,
    name: String,
    min_item_size: usize,
    max_item_size: usize,

    /// Sends requests to the event loop. `None` once the queue is closed.
    /// Dropping the sender tells the event loop to exit.
    requests: RwLock<Option<Sender<Request>>>,
    out_rx: Receiver<Vec<u8>>,
    empty_rx: Receiver<()>,
    done_rx: Receiver<()>,
    close_state: Mutex<CloseState>,
}

/// Whether the event loop is running, or the result of closing the queue.
enum CloseState {
    Running(JoinHandle<Result<()>>),
    Closed(Result<()>),
}

impl Queue {
    /// Creates a queue with default options that stores its files in dir.
    /// The directory is created if it does not exist, but its parent must
    /// exist. A queue that stores different items must use a different
    /// directory. Use [`Queue::builder`] to set options.
    ///
    /// # Errors
    ///
    /// Returns an error if the directory cannot be created or written to, or
    /// if it holds a directory with the name of a queue file.
    pub fn new(dir: impl Into<PathBuf>) -> Result<Self> {
        Builder::new(dir).build()
    }

    /// Returns a [`Builder`] to configure a queue that stores its files in
    /// dir.
    pub fn builder(dir: impl Into<PathBuf>) -> Builder {
        Builder::new(dir)
    }

    /// Returns the directory where queue files are stored.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Returns the last element of the directory path, which serves as the
    /// queue's name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the channel to receive items from. The channel is
    /// disconnected when the queue is closed.
    ///
    /// Use it with [`empty`](Queue::empty) in a
    /// [`select!`](crossbeam_channel::select) to read until there are no
    /// more items.
    #[must_use]
    pub fn out(&self) -> &Receiver<Vec<u8>> {
        &self.out_rx
    }

    /// Returns a channel that is ready to receive from whenever the queue is
    /// empty. This is useful for exiting a select when there are currently
    /// no more queued items to read. The channel is disconnected when the
    /// queue is closed.
    #[must_use]
    pub fn empty(&self) -> &Receiver<()> {
        &self.empty_rx
    }

    /// Returns a channel that is disconnected when the queue is closed. No
    /// message is ever sent on it.
    #[must_use]
    pub fn done(&self) -> &Receiver<()> {
        &self.done_rx
    }

    /// Writes an item to the queue.
    ///
    /// When memory is full, `put` starts an asynchronous write of the tail
    /// queue to disk, and only waits if a previous write is still in
    /// progress. If an asynchronous write fails, its items are kept in
    /// memory and the next write is retried synchronously.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidItemSize`] if the item is too small or too
    /// large, [`Error::Closed`] if the queue is closed, and
    /// [`Error::WriteFailed`] if the retried overflow write also fails. The
    /// item is not enqueued if an error is returned.
    pub fn put(&self, item: impl Into<Vec<u8>>) -> Result<()> {
        let item = item.into();
        check_item_size(item.len(), self.min_item_size, self.max_item_size)?;
        self.request(|r| Request::Put(item, r))?.into_done()
    }

    /// Enqueues all items in a single visit to the event loop.
    ///
    /// # Errors
    ///
    /// Returns the first error encountered, whether from size validation or
    /// from writing overflow to disk, or [`Error::Closed`] if the queue is
    /// closed. Items before the failing one are already enqueued, and the
    /// failing item and those after it are not. As with [`put`](Queue::put),
    /// an overflow write error is returned only when a failed asynchronous
    /// write is retried and fails again.
    pub fn put_batch<I>(&self, items: I) -> Result<()>
    where
        I: IntoIterator,
        I::Item: Into<Vec<u8>>,
    {
        let mut items: Vec<Vec<u8>> = items.into_iter().map(Into::into).collect();
        if items.len() <= 1 {
            return items.pop().map_or(Ok(()), |item| self.put(item));
        }
        self.request(|r| Request::PutBatch(items, r))?.into_done()
    }

    /// Removes up to max items from the queue in a single visit to the event
    /// loop, and appends them to dst. Returns the number of items appended,
    /// which is 0 if the queue is empty or if max is 0. The capacity of dst
    /// is reused, so that draining repeatedly into the same vector does not
    /// allocate.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Closed`] if the queue is closed.
    pub fn drain(&self, dst: &mut Vec<Vec<u8>>, max: usize) -> Result<usize> {
        if max == 0 {
            return Ok(0);
        }
        let start = dst.len();
        // If the event loop exits without responding, the items in dst are
        // lost along with the request.
        *dst = self
            .request(|r| Request::Drain(mem::take(dst), max, r))?
            .into_drained();
        Ok(dst.len().saturating_sub(start))
    }

    /// Removes all items from the queue, and every queue file from its
    /// directory.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Closed`] if the queue is closed, or an error if a
    /// queue file cannot be removed.
    pub fn clear(&self) -> Result<()> {
        self.request(Request::Clear)?.into_done()
    }

    /// Returns information about the queue's internal state. It waits for
    /// any in-progress overflow write to finish, so that `files` lists only
    /// files that exist on disk.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Closed`] if the queue is closed.
    pub fn stats(&self) -> Result<Stats> {
        Ok(self.request(Request::Stats)?.into_stats())
    }

    /// Closes the queue, writing the items in memory to disk so that a queue
    /// created in the same directory reads them. After the queue is closed,
    /// other methods return [`Error::Closed`], and the [`out`](Queue::out),
    /// [`empty`](Queue::empty), and [`done`](Queue::done) channels are
    /// disconnected.
    ///
    /// `close` is idempotent and returns the same result each time it is
    /// called.
    ///
    /// # Errors
    ///
    /// Returns an error if the items in memory cannot be written to disk, if
    /// an unused queue file cannot be removed, or [`Error::Panicked`] if the
    /// event loop panicked.
    pub fn close(&self) -> Result<()> {
        self.requests
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .take();

        let mut state = self
            .close_state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let result = match mem::replace(&mut *state, CloseState::Closed(Ok(()))) {
            CloseState::Running(handle) => handle.join().unwrap_or(Err(Error::Panicked)),
            CloseState::Closed(result) => result,
        };
        *state = CloseState::Closed(result.clone());
        result
    }

    /// Sends the request that `make_req` makes to the event loop, and waits
    /// for its response.
    fn request(&self, make_req: impl FnOnce(Responder) -> Request) -> Result<Response> {
        // Hold the read lock while waiting, so that close waits for the
        // request to finish.
        let requests = self.requests.read().unwrap_or_else(PoisonError::into_inner);
        let req_tx = requests.as_ref().ok_or(Error::Closed)?;
        call(req_tx, make_req).ok_or(Error::Closed)
    }
}

/// Checks that an item's size is within min..=max.
fn check_item_size(size: usize, min: usize, max: usize) -> Result<()> {
    if size < min || size > max {
        return Err(Error::InvalidItemSize { size, min, max });
    }
    Ok(())
}

impl Drop for Queue {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

impl std::fmt::Debug for Queue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Queue")
            .field("dir", &self.dir)
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// A request to the event loop. Each carries the [`Responder`] that the
/// event loop sends its result with, so that concurrent callers cannot
/// receive each other's results.
enum Request {
    Put(Vec<u8>, Responder),
    PutBatch(Vec<Vec<u8>>, Responder),
    Drain(Vec<Vec<u8>>, usize, Responder),
    Clear(Responder),
    Stats(Responder),
}

/// The result of a [`Request`].
enum Response {
    Done(Result<()>),
    Drained(Vec<Vec<u8>>),
    Stats(Stats),
}

impl Response {
    fn into_done(self) -> Result<()> {
        match self {
            Response::Done(res) => res,
            _ => unreachable!("expected a Done response"),
        }
    }

    fn into_drained(self) -> Vec<Vec<u8>> {
        match self {
            Response::Drained(items) => items,
            _ => unreachable!("expected a Drained response"),
        }
    }

    fn into_stats(self) -> Stats {
        match self {
            Response::Stats(stats) => stats,
            _ => unreachable!("expected a Stats response"),
        }
    }
}

/// A response, sent with the sender of the reply channel it is sent on, so
/// that the caller can reuse the channel for its next request.
struct Reply {
    rsp: Response,
    tx: Sender<Reply>,
}

/// Sends the response to a request. It holds the only sender of the
/// caller's reply channel, so if the event loop exits without responding,
/// the channel is disconnected and the caller does not wait forever.
struct Responder(Sender<Reply>);

impl Responder {
    fn send(self, rsp: Response) {
        let tx = self.0.clone();
        let _ = self.0.send(Reply { rsp, tx });
    }
}

thread_local! {
    /// The reply channel of the calling thread. A thread waits for one
    /// response at a time, so one channel serves all of its requests, to all
    /// queues, without allocating a channel for each. It is `None` while a
    /// request is in progress, and until the thread's first request.
    static REPLY_CHANNEL: Cell<Option<(Sender<Reply>, Receiver<Reply>)>> =
        const { Cell::new(None) };
}

/// Sends the request that `make_req` makes to the event loop, and waits for
/// its response. Returns `None` if the event loop exits without responding.
fn call(req_tx: &Sender<Request>, make_req: impl FnOnce(Responder) -> Request) -> Option<Response> {
    let (tx, rx) = REPLY_CHANNEL
        .try_with(Cell::take)
        .ok()
        .flatten()
        .unwrap_or_else(|| bounded(1));
    req_tx.send(make_req(Responder(tx))).ok()?;
    let reply = rx.recv().ok()?;
    let _ = REPLY_CHANNEL.try_with(|c| c.set(Some((reply.tx, rx))));
    Some(reply.rsp)
}

/// The event loop's ends of the channels it shares with the [`Queue`].
struct Channels {
    req_rx: Receiver<Request>,
    out_tx: Sender<Vec<u8>>,
    empty_tx: Sender<()>,
    snap_interval: Option<Duration>,
}

/// An overflow file write, sent to the writer thread.
struct WriteJob {
    path: PathBuf,
    items: VecDeque<Vec<u8>>,
}

/// The result of a [`WriteJob`].
struct WriteResult {
    /// The items written, returned so that the event loop gets back the
    /// queue that holds them.
    items: VecDeque<Vec<u8>>,
    result: Result<()>,
}

/// The state of the overflow file writes, which the writer thread does one
/// at a time.
enum WriteState {
    /// No write is in progress. It holds the empty queue that the tail queue
    /// is swapped with when the next write starts.
    Idle(VecDeque<Vec<u8>>),
    /// A write is in progress, and the writer thread owns the queue being
    /// written.
    Writing {
        /// Number of the file being written.
        file_num: i64,
        /// Bytes of the items being written.
        bytes: usize,
    },
}

/// Reads the queue directory and returns the numbers of the queue files in
/// it, in order. Temp files left by interrupted writes are removed.
fn read_queue_dir(dir: &Path) -> Result<VecDeque<i64>> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(VecDeque::new()),
        Err(err) => return Err(Error::io("read directory", dir, err)),
    };
    let mut files = Vec::new();
    for ent in entries {
        let ent = ent.map_err(|err| Error::io("read directory", dir, err))?;
        let name = ent.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let is_dir = ent.file_type().is_ok_and(|t| t.is_dir());
        let Some(file_num) = file::parse_file_num(name) else {
            if file::is_temp_file_name(name) && !is_dir {
                // A queue file write was interrupted, such as by the process
                // being killed, before its temp file was renamed. Only this
                // queue uses the directory, so no write can be in progress.
                if let Err(err) = fs::remove_file(ent.path()) {
                    if err.kind() != ErrorKind::NotFound {
                        error!(name, err = %err, "failed to remove temp file");
                    }
                }
            }
            continue;
        };
        if is_dir {
            return Err(Error::IsDirectory(ent.path()));
        }
        files.push(file_num);
    }
    files.sort_unstable();
    Ok(files.into())
}

/// The queue state, owned by the event loop thread. All state changes happen
/// on that thread, so no other synchronization is needed.
struct EventLoop {
    dir: PathBuf,
    gzip: bool,
    min_item_size: usize,
    max_item_size: usize,
    /// Byte limit of each of the head and tail queues.
    max_bytes: usize,
    /// Item limit of each of the head and tail queues.
    max_items: usize,
    snapshots: bool,

    /// Numbers of the overflow files, in order.
    files: VecDeque<i64>,
    /// The read-from queue, holding the oldest items.
    head: VecDeque<Vec<u8>>,
    head_bytes: usize,
    /// The write-to queue, holding the newest items.
    tail: VecDeque<Vec<u8>>,
    tail_bytes: usize,

    /// Overflow files are written asynchronously by the writer thread.
    write: WriteState,
    /// The last write error. It makes the next flush synchronous.
    write_err: Option<Error>,

    /// Writes snapshots and other synchronous writes.
    writer: FileWriter,

    /// Counts puts and reads, so that an idle queue can be detected.
    snap_count: u64,
    prev_snap_count: u64,
}

impl EventLoop {
    fn run(mut self, ch: &Channels) -> Result<()> {
        let (writer_thread, mut writes) = match spawn_writer(self.gzip) {
            Ok(writer) => writer,
            Err(err) => {
                let mut errs = vec![Error::io("spawn writer thread for", &self.dir, err)];
                errs.extend(self.shutdown().err());
                return Error::join(flatten(errs));
            }
        };

        if !self.files.is_empty() {
            let bytes_loaded = self.load_queue_from_file(&mut writes, false);
            if !self.head.is_empty() {
                self.head_bytes = bytes_loaded;
                self.snap_count += 1;
            }
        }

        let snap_tick = ch.snap_interval.map(tick);
        let write_done = writes.done_rx.clone();

        // Items are sent on out while the head queue has any, and the empty
        // signal is sent while it has none. The two sets of operations are
        // built once and reused, and both put each operation at the same
        // index.
        let snap_rx = snap_tick.as_ref();
        let mut sel_items =
            build_select(&ch.req_rx, &write_done, snap_rx, |sel| sel.send(&ch.out_tx));
        let mut sel_empty = build_select(&ch.req_rx, &write_done, snap_rx, |sel| {
            sel.send(&ch.empty_tx)
        });
        let mut sel_requests = Select::new();
        let ops = [
            sel_requests.recv(&ch.req_rx),
            sel_requests.recv(&write_done),
        ];
        debug_assert_eq!(ops, [REQ_OP, WRITE_DONE_OP]);

        loop {
            debug_assert!(
                !self.head.is_empty() || (self.tail.is_empty() && self.files.is_empty()),
                "head queue empty while items remain: tail={} files={:?}",
                self.tail.len(),
                self.files
            );

            let has_items = !self.head.is_empty();
            let sel = if has_items {
                &mut sel_items
            } else {
                &mut sel_empty
            };
            let oper = select_spinning(sel, &mut sel_requests);
            match oper.index() {
                REQ_OP => {
                    let Ok(req) = oper.recv(&ch.req_rx) else {
                        // The queue is closed.
                        self.finish_write(&mut writes);
                        break;
                    };
                    self.handle_request(&mut writes, req);
                }
                OUT_OR_EMPTY_OP if has_items => {
                    let _ = oper.send(&ch.out_tx, self.pop_head());
                    self.snap_count += 1;
                    if self.head.is_empty() {
                        self.refill_head(&mut writes);
                    }
                }
                OUT_OR_EMPTY_OP => {
                    let _ = oper.send(&ch.empty_tx, ());
                }
                WRITE_DONE_OP => {
                    let done = oper
                        .recv(&write_done)
                        .expect("overflow writer thread exited");
                    self.write_complete(done);
                }
                SNAP_OP => {
                    let _ = oper.recv(snap_tick.as_ref().expect("snapshot ticker"));
                    self.snapshot_tick(&mut writes);
                }
                _ => unreachable!("unknown select operation"),
            }
        }

        // Stop the writer thread. No write is in progress.
        writes.job_tx = None;
        let _ = writer_thread.join();
        self.shutdown()
    }

    fn handle_request(&mut self, writes: &mut Writes, req: Request) {
        match req {
            Request::Put(item, rsp) => {
                self.snap_count += 1;
                rsp.send(Response::Done(self.put_item(writes, item)));
            }
            Request::PutBatch(items, rsp) => {
                self.snap_count += 1;
                let mut res = Ok(());
                for item in items {
                    res = check_item_size(item.len(), self.min_item_size, self.max_item_size)
                        .and_then(|()| self.put_item(writes, item));
                    if res.is_err() {
                        break;
                    }
                }
                rsp.send(Response::Done(res));
            }
            Request::Drain(mut dst, max, rsp) => {
                let n = self.drain(writes, &mut dst, max);
                self.snap_count += n as u64;
                rsp.send(Response::Drained(dst));
            }
            Request::Clear(rsp) => {
                rsp.send(Response::Done(self.clear(writes)));
            }
            Request::Stats(rsp) => {
                // Wait for any in-progress write so that files lists only
                // files that exist on disk.
                self.finish_write(writes);
                rsp.send(Response::Stats(Stats {
                    max_q_bytes: self.max_bytes,
                    max_q_len: self.max_items,
                    head_q_bytes: self.head_bytes,
                    head_q_len: self.head.len(),
                    tail_q_bytes: self.tail_bytes,
                    tail_q_len: self.tail.len(),
                    files: self.file_names(),
                }));
            }
        }
    }

    /// Removes the item at the front of the head queue. It is only called
    /// when the head queue is not empty.
    fn pop_head(&mut self) -> Vec<u8> {
        let item = self.head.pop_front().expect("head queue not empty");
        self.head_bytes -= item.len();
        item
    }

    fn put_item(&mut self, writes: &mut Writes, item: Vec<u8>) -> Result<()> {
        let size = item.len();
        if self.files.is_empty() && self.tail.is_empty() {
            if self.head_has_room() {
                self.head.push_back(item);
                self.head_bytes += size;
            } else {
                self.tail.push_back(item);
                self.tail_bytes += size;
            }
            return Ok(());
        }
        if self.tail_has_room() {
            self.tail.push_back(item);
            self.tail_bytes += size;
            return Ok(());
        }
        // The tail queue is full. Shift items into the head queue if
        // possible, otherwise flush the tail queue to disk.
        if self.files.is_empty() && self.head_has_room() {
            while let Some(moved) = self.tail.pop_front() {
                self.head_bytes += moved.len();
                self.tail_bytes -= moved.len();
                self.head.push_back(moved);
                if !self.head_has_room() {
                    break;
                }
            }
        } else {
            self.flush_tail(writes)?;
        }
        self.tail.push_back(item);
        self.tail_bytes += size;
        Ok(())
    }

    fn head_has_room(&self) -> bool {
        self.head.len() < self.max_items && self.head_bytes < self.max_bytes
    }

    fn tail_has_room(&self) -> bool {
        self.tail.len() < self.max_items && self.tail_bytes < self.max_bytes
    }

    /// Returns the number of the file being written, if a write is in
    /// progress.
    fn writing_file(&self) -> Option<i64> {
        match self.write {
            WriteState::Idle(_) => None,
            WriteState::Writing { file_num, .. } => Some(file_num),
        }
    }

    /// Refills the empty head queue from the next overflow file, or else
    /// from the tail queue. Returns false if there are no more items.
    fn refill_head(&mut self, writes: &mut Writes) -> bool {
        if !self.files.is_empty() {
            let bytes_loaded = if self.snapshots {
                // Note the number of the current tail snapshot before
                // loading. If no overflow files remain after the load, file
                // numbering resets to 1, so a stale tail snapshot at this
                // number must be removed now, or it would be replayed after
                // the queue is reopened.
                let tail_snap_num = self.next_file_num();
                let bytes_loaded = self.load_queue_from_file(writes, true);
                if self.files.is_empty() {
                    let path = self.file_path(tail_snap_num);
                    if let Err(err) = file::remove_if_exists(&path) {
                        error!(err = %Report(&err), "failed to remove snapshot");
                    }
                }
                bytes_loaded
            } else {
                self.load_queue_from_file(writes, true)
            };
            if !self.head.is_empty() {
                self.head_bytes = bytes_loaded;
                return true;
            }
        }
        if !self.tail.is_empty() {
            // O(1) promotion: swap instead of moving all items.
            mem::swap(&mut self.head, &mut self.tail);
            self.head_bytes = self.tail_bytes;
            self.tail_bytes = 0;
            return true;
        }
        false
    }

    fn drain(&mut self, writes: &mut Writes, dst: &mut Vec<Vec<u8>>, max: usize) -> usize {
        let mut n = 0;
        loop {
            while n < max {
                let Some(item) = self.head.pop_front() else {
                    break;
                };
                self.head_bytes -= item.len();
                dst.push(item);
                n += 1;
            }
            if self.head.is_empty() && !self.refill_head(writes) {
                break;
            }
            if n == max {
                break;
            }
        }
        n
    }

    fn clear(&mut self, writes: &mut Writes) -> Result<()> {
        // Wait for any in-progress write so that its file is not created
        // after the files are removed.
        self.finish_write(writes);
        self.write_err = None;
        self.snap_count = 0;
        self.head.clear();
        self.head_bytes = 0;
        self.tail.clear();
        self.tail_bytes = 0;

        // Remove every queue file in the directory, not only those in files,
        // to include snapshots and any file whose earlier removal failed.
        self.files.clear();
        self.remove_unused_files(|_| false)
    }

    fn snapshot_tick(&mut self, writes: &mut Writes) {
        // snap_count == prev_snap_count means that there was no put or read
        // since the last tick, so the queue is idle. Under load, overflow
        // I/O already handles persistence.
        if self.snap_count > 0 && self.snap_count == self.prev_snap_count {
            // Snapshot files are numbered after the overflow files, so any
            // in-progress write must complete first.
            self.finish_write(writes);
            let mut snapshot_tail = true;
            // If overflow files exist and the tail queue is full, write it
            // as a regular overflow file instead of a tail snapshot. The tail
            // cannot move directly to the head anyway, so this avoids writing
            // both a tail snapshot and, after another put, an overflow file.
            if !self.files.is_empty() && !self.tail_has_room() {
                match self.save_tail_to_next_file() {
                    Ok(()) => self.tail_bytes = 0,
                    Err(err) => error!(err = %Report(&err), "failed to save tail queue to file"),
                }
                snapshot_tail = false;
            }

            if let Err(err) = self.snapshot_mem_queue(snapshot_tail, false) {
                error!(err = %Report(&err), "failed to save snapshot to file");
                // Increment so that the next tick sees a changed count and
                // skips, giving two full intervals before the next attempt.
                self.snap_count += 1;
                return;
            }
            self.snap_count = 0;
        }
        self.prev_snap_count = self.snap_count;
    }

    /// Writes the queues to disk and removes unused queue files, when the
    /// queue is closed.
    fn shutdown(&mut self) -> Result<()> {
        let mut errs = Vec::new();
        if let Err(err) = self.snapshot_mem_queue(true, true) {
            errs.push(err);
        }
        // A stale file whose removal failed while the queue was running is
        // not removed later if file numbering has reset, and would be
        // replayed when the queue is reopened. Remove every queue file that
        // is not in use: the snapshots and the files in files.
        let mut in_use: HashSet<i64> = self.files.iter().copied().collect();
        in_use.insert(0);
        in_use.insert(self.next_file_num());
        if let Err(err) = self.remove_unused_files(|n| in_use.contains(&n)) {
            errs.push(err);
        }
        self.files.clear();
        Error::join(flatten(errs))
    }

    /// Hands the tail queue to the writer thread, to write to the next
    /// overflow file. The file number is added to files immediately, so that
    /// numbering stays sequential; reading that file waits for the write.
    fn start_write(&mut self, writes: &mut Writes) {
        let file_num = self.next_file_num();
        let path = self.file_path(file_num);
        let bytes = mem::take(&mut self.tail_bytes);
        let writing = WriteState::Writing { file_num, bytes };
        let WriteState::Idle(empty) = mem::replace(&mut self.write, writing) else {
            unreachable!("start_write called while a write is in progress");
        };
        let items = mem::replace(&mut self.tail, empty);
        self.files.push_back(file_num);
        let job_tx = writes.job_tx.as_ref().expect("writer thread running");
        if let Err(err) = job_tx.send(WriteJob { path, items }) {
            self.write_complete(WriteResult {
                items: err.0.items,
                result: Err(Error::WriterExited),
            });
        }
    }

    /// Handles the result of an overflow write.
    fn write_complete(&mut self, done: WriteResult) {
        let WriteResult { mut items, result } = done;
        let WriteState::Writing { file_num, bytes } = self.write else {
            unreachable!("write completed while no write is in progress");
        };
        debug_assert_eq!(
            self.files.back(),
            Some(&file_num),
            "file being written is not the last queue file, files: {:?}",
            self.file_names()
        );
        match result {
            Ok(()) => {
                items.clear();
                self.write = WriteState::Idle(items);
                self.write_err = None;
            }
            Err(err) => {
                let path = self.file_path(file_num);
                error!(path = %path.display(), err = %Report(&err), "failed to write overflow file");
                // The failed write did not replace any file already at its
                // path. That can only be a tail snapshot written while this
                // was the next file number, and it is stale because the items
                // are back in memory. Remove it, since file numbering may
                // reset before it is overwritten, which would leave it to be
                // replayed after the queue is reopened.
                if let Err(err) = file::remove_if_exists(&path) {
                    error!(path = %path.display(), err = %Report(&err), "failed to remove stale snapshot");
                }
                // No other file is added while a write is in progress, so the
                // failed file is the last one.
                if self.files.back() == Some(&file_num) {
                    self.files.pop_back();
                }
                // The items are older than everything in the tail queue, so
                // put them in front of it to keep them in order.
                items.append(&mut self.tail);
                self.write = WriteState::Idle(mem::replace(&mut self.tail, items));
                self.tail_bytes += bytes;
                self.write_err = Some(err);
            }
        }
    }

    /// Waits for any in-progress write to complete.
    fn finish_write(&mut self, writes: &mut Writes) {
        if self.writing_file().is_some() {
            let done = writes
                .done_rx
                .recv()
                .expect("overflow writer thread exited");
            self.write_complete(done);
        }
    }

    /// Writes the tail queue to the next overflow file. Only one write is
    /// allowed at a time, so this first waits for any write already in
    /// progress.
    fn flush_tail(&mut self, writes: &mut Writes) -> Result<()> {
        self.finish_write(writes);
        if self.write_err.is_some() {
            // The previous write failed and its items were returned to the
            // tail queue. Retry synchronously, so that a persistent write
            // failure is reported to the caller instead of growing memory
            // without bound.
            self.start_write(writes);
            self.finish_write(writes);
            if let Some(err) = &self.write_err {
                return Err(Error::WriteFailed(Box::new(err.clone())));
            }
            return Ok(());
        }
        self.start_write(writes);
        Ok(())
    }

    /// Loads the next readable file into the empty head queue. On error the
    /// file is renamed with the .bad extension rather than deleted. A
    /// partial read keeps the items that were loaded. If `await_write` is
    /// true, a file that is still being written is waited for before it is
    /// read. Returns the number of item bytes loaded.
    fn load_queue_from_file(&mut self, writes: &mut Writes, await_write: bool) -> usize {
        let mut bytes_loaded = 0;
        while let Some(&file_num) = self.files.front() {
            if !self.head.is_empty() {
                break;
            }
            if await_write && self.writing_file() == Some(file_num) {
                // If the write fails, its file is removed from files.
                self.finish_write(writes);
                if self.files.is_empty() {
                    break;
                }
            }
            let file_num = self.files.pop_front().expect("files not empty");
            let mut path = self.file_path(file_num);

            let mut res = self.read_file(&path);
            if let Err(ReadError::NotFound) = res {
                // The gzip setting may have changed since the file was
                // written. Try the opposite extension before giving up.
                path = file::toggle_gzip_ext(&path);
                res = self.read_file(&path);
            }
            match res {
                Ok(loaded) => bytes_loaded = loaded,
                Err(ReadError::NotFound) => {
                    bytes_loaded = 0;
                    continue; // read next file
                }
                Err(ReadError::IsDirectory) => {
                    bytes_loaded = 0;
                    error!(path = %path.display(), err = "queue file is a directory", "failed to load file");
                    continue; // read next file
                }
                Err(ReadError::Failed { loaded, source }) => {
                    bytes_loaded = loaded;
                    error!(path = %path.display(), err = %source, "failed to load file");
                    quarantine_bad_file(&path);
                    continue; // read next file
                }
            }
            if let Err(err) = file::remove(&path) {
                error!(path = %path.display(), err = %err, "failed to remove file");
                if err.kind() != ErrorKind::NotFound {
                    quarantine_bad_file(&path);
                }
            }
        }
        bytes_loaded
    }

    fn read_file(&mut self, path: &Path) -> Result<usize, ReadError> {
        file::read_queue_file(path, self.min_item_size, self.max_item_size, &mut self.head)
    }

    fn next_file_num(&self) -> i64 {
        self.files.back().map_or(1, |n| n + 1)
    }

    fn file_path(&self, file_num: i64) -> PathBuf {
        self.dir.join(file::make_file_name(file_num, self.gzip))
    }

    fn file_names(&self) -> Vec<String> {
        self.files
            .iter()
            .map(|&n| file::make_file_name(n, self.gzip))
            .collect()
    }

    fn save_tail_to_next_file(&mut self) -> Result<()> {
        let file_num = self.next_file_num();
        let path = self.file_path(file_num);
        self.writer.save(&path, &self.tail, self.gzip, false)?;
        self.files.push_back(file_num);
        self.tail.clear();
        Ok(())
    }

    /// Writes the head queue to file 0, which is always loaded first, and,
    /// if `snapshot_tail` is true, the tail queue to the next file number. An
    /// empty queue's snapshot file is removed instead.
    fn snapshot_mem_queue(&mut self, snapshot_tail: bool, sync: bool) -> Result<()> {
        let mut errs = Vec::new();

        let path = self.file_path(0);
        let res = if self.head.is_empty() {
            file::remove_if_exists(&path)
        } else {
            self.writer.save(&path, &self.head, self.gzip, sync)
        };
        if let Err(err) = res {
            errs.push(err);
        }

        if snapshot_tail {
            let path = self.file_path(self.next_file_num());
            let res = if self.tail.is_empty() {
                file::remove_if_exists(&path)
            } else {
                self.writer.save(&path, &self.tail, self.gzip, sync)
            };
            if let Err(err) = res {
                errs.push(err);
            }
        }

        Error::join(flatten(errs))
    }

    /// Removes each queue file in the queue directory whose number is not in
    /// use. Files are matched by number under either extension, since the
    /// gzip setting may have changed since a file was written.
    fn remove_unused_files(&self, in_use: impl Fn(i64) -> bool) -> Result<()> {
        let entries = match fs::read_dir(&self.dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(Error::io("read directory", &self.dir, err)),
        };
        let mut errs = Vec::new();
        for ent in entries {
            let ent = match ent {
                Ok(ent) => ent,
                Err(err) => {
                    errs.push(Error::io("read directory", &self.dir, err));
                    break;
                }
            };
            let name = ent.file_name();
            let Some(file_num) = name.to_str().and_then(file::parse_file_num) else {
                continue;
            };
            if in_use(file_num) {
                continue;
            }
            let path = ent.path();
            if let Err(err) = file::remove_if_exists(&path) {
                errs.push(err);
            }
        }
        Error::join(errs)
    }
}

/// Index of each operation in the event loop's [`Select`].
const REQ_OP: usize = 0;
const WRITE_DONE_OP: usize = 1;
const OUT_OR_EMPTY_OP: usize = 2;
const SNAP_OP: usize = 3;

/// Builds the event loop's [`Select`], with `out_or_empty` adding the send on
/// either the out or the empty channel.
fn build_select<'a>(
    req_rx: &'a Receiver<Request>,
    write_done: &'a Receiver<WriteResult>,
    snap_tick: Option<&'a Receiver<Instant>>,
    out_or_empty: impl FnOnce(&mut Select<'a>) -> usize,
) -> Select<'a> {
    let mut sel = Select::new();
    let ops = [
        sel.recv(req_rx),
        sel.recv(write_done),
        out_or_empty(&mut sel),
    ];
    debug_assert_eq!(ops, [REQ_OP, WRITE_DONE_OP, OUT_OR_EMPTY_OP]);
    if let Some(t) = snap_tick {
        let op = sel.recv(t);
        debug_assert_eq!(op, SNAP_OP);
    }
    sel
}

/// How long the event loop polls for a ready operation before it blocks.
/// Blocking parks the thread, and waking it takes microseconds, which is
/// many times the cost of handling a request. Requests from a busy caller
/// arrive well within this time, so they are handled without the event loop
/// being parked and woken for each one.
const SPIN_TIME: Duration = Duration::from_micros(20);

/// Number of spin loop hints between polls.
const SPIN_PAUSES: usize = 8;

/// Every this many polls, all operations are polled; the other polls check
/// only the lock-free request and write completion channels. Polling a
/// zero-capacity channel, such as out or empty, takes the lock that a thread
/// receiving from it needs, so polling it too often slows consumers down
/// instead of speeding them up, and polling it too rarely lets a waiting
/// consumer park.
const FULL_POLL_EVERY: usize = 4;

/// Waits for an operation of sel to be ready, polling for up to
/// [`SPIN_TIME`] before blocking. Between polls of sel, it polls requests,
/// which holds only the lock-free request and write completion channels of
/// sel, at the same indices.
fn select_spinning<'a>(sel: &mut Select<'a>, requests: &mut Select<'a>) -> SelectedOperation<'a> {
    if let Ok(oper) = sel.try_select() {
        return oper;
    }
    let start = Instant::now();
    let mut n = 0usize;
    loop {
        for _ in 0..SPIN_PAUSES {
            std::hint::spin_loop();
        }
        n += 1;
        let res = if n % FULL_POLL_EVERY == 0 {
            if start.elapsed() >= SPIN_TIME {
                return sel.select();
            }
            sel.try_select()
        } else {
            requests.try_select()
        };
        if let Ok(oper) = res {
            return oper;
        }
    }
}

/// Starts the thread that writes overflow files, and returns its handle and
/// the event loop's ends of the channels to it.
fn spawn_writer(gzip: bool) -> std::io::Result<(JoinHandle<()>, Writes)> {
    let (job_tx, job_rx) = unbounded::<WriteJob>();
    let (done_tx, done_rx) = unbounded::<WriteResult>();
    let dispatch = tracing::dispatcher::get_default(Dispatch::clone);
    let handle = thread::Builder::new()
        .name(format!(
            "{}-writer",
            thread::current().name().unwrap_or("cascadeq")
        ))
        .spawn(move || {
            tracing::dispatcher::with_default(&dispatch, || {
                let mut writer = FileWriter::new();
                for job in job_rx {
                    let result = writer.save(&job.path, &job.items, gzip, false);
                    let done = WriteResult {
                        items: job.items,
                        result,
                    };
                    if done_tx.send(done).is_err() {
                        break;
                    }
                }
            });
        })?;
    let writes = Writes {
        job_tx: Some(job_tx),
        done_rx,
    };
    Ok((handle, writes))
}

/// The event loop's ends of the channels to the writer thread.
struct Writes {
    /// Sends jobs to the writer thread. Dropping it stops the thread.
    job_tx: Option<Sender<WriteJob>>,
    done_rx: Receiver<WriteResult>,
}

/// Renames a file that could not be read with the .bad extension. If a file
/// by that name is a directory, a number suffix from .1 to .9 is added.
fn quarantine_bad_file(path: &Path) {
    let bad_path = file::path_with_suffix(path, file::BAD_FILE_EXT);
    let mut new_path = bad_path.clone();
    let mut n = 0;
    loop {
        match file::rename_no_dir(path, &new_path) {
            Ok(()) => {
                let new_name = new_path.file_name().unwrap_or_default().to_string_lossy();
                info!(new_name = %new_name, "renamed bad file");
                return;
            }
            Err(err) if err.kind() == ErrorKind::AlreadyExists && n < 9 => {
                n += 1;
                new_path = file::path_with_suffix(&bad_path, &format!(".{n}"));
            }
            Err(err) => {
                error!(path = %path.display(), err = %err, "failed to rename bad file");
                return;
            }
        }
    }
}

/// Flattens nested [`Error::Multiple`] errors into one list.
fn flatten(errs: Vec<Error>) -> Vec<Error> {
    let mut out = Vec::with_capacity(errs.len());
    for err in errs {
        match err {
            Error::Multiple(inner) => out.extend(flatten(inner)),
            err => out.push(err),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A request dropped without a response, as when the event loop panics,
    /// must not leave the caller waiting, and the thread's next request must
    /// still get its response.
    #[test]
    fn call_survives_dropped_request() {
        let (req_tx, req_rx) = unbounded::<Request>();
        let server = thread::spawn(move || {
            // Drop the first request without responding, then answer the
            // rest.
            drop(req_rx.recv().unwrap());
            for req in req_rx {
                if let Request::Clear(rsp) = req {
                    rsp.send(Response::Done(Ok(())));
                }
            }
        });
        assert!(call(&req_tx, Request::Clear).is_none());
        for _ in 0..3 {
            assert!(matches!(
                call(&req_tx, Request::Clear),
                Some(Response::Done(Ok(())))
            ));
        }
        drop(req_tx);
        server.join().unwrap();
    }
}
