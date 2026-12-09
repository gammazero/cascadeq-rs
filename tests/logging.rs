//! Tests that check what the queue logs.
//!
//! These tests run one at a time, in their own test binary. Tracing caches,
//! for each log call site, whether any dispatcher is interested in it. A call
//! site that is first used while another thread creates a dispatcher can
//! cache a stale answer, and miss the dispatcher of a test. Running these
//! tests serially, apart from the tests that create no dispatcher, means that
//! no dispatcher is created while a call site is first used.

mod common;

use std::fs;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::Duration;

use cascadeq::{Queue, Stats};
use common::*;

static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(PoisonError::into_inner)
}

fn assert_empty(stats: &Stats) {
    assert!(
        stats.head_q_len == 0
            && stats.tail_q_len == 0
            && stats.files.is_empty()
            && stats.head_q_bytes == 0
            && stats.tail_q_bytes == 0,
        "queue is not empty: {stats:?}"
    );
}

/// Reads while the write of the only overflow file is in progress, and that
/// write fails. The read must wait for the write, then find no file to load
/// and take the items returned to the tail queue instead.
#[test]
fn read_waits_for_failed_write() {
    let _serial = serial();
    const ITEM_COUNT: usize = 33;
    const ITEM_SIZE: usize = 512 * 1024;

    let tmp = tempfile::tempdir().unwrap();
    let logs = LogBuf::default();
    let q = make_queue(
        Queue::builder(tmp.path())
            .gzip(true)
            .logger(logs.dispatch(tracing::Level::INFO))
            .max_mem_items(32)
            .max_item_size(ITEM_SIZE)
            .max_memory(64 * 1024 * 1024),
    );

    // A non-empty directory with the name of the first overflow file makes
    // the final rename of that write fail, after all the data is written.
    let block_dir = q.dir().join("cq-1.dat.gz");
    make_blocking_dir(&block_dir);

    // Large incompressible items make the gzip write slow, so the write is
    // still in progress when the drain below needs the file.
    let items = large_items(ITEM_COUNT, ITEM_SIZE, 1);

    // Items 0-15 fill the head queue and 16-31 fill the tail queue. Item 32
    // starts the asynchronous write of items 16-31 to file 1.
    for item in &items {
        q.put(item.clone()).unwrap();
    }

    let mut dst = Vec::new();
    assert_eq!(q.drain(&mut dst, ITEM_COUNT + 1).unwrap(), ITEM_COUNT);
    for (i, item) in dst.iter().enumerate() {
        assert!(*item == items[i], "item {i} does not match");
    }
    assert!(logs.contents().contains("failed to write overflow file"));
    assert_empty(&q.stats().unwrap());

    // Remove the blocking directory so that the close snapshot succeeds.
    fs::remove_dir_all(&block_dir).unwrap();
}

#[cfg(unix)]
fn same_file(a: &fs::Metadata, b: &fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    a.dev() == b.dev() && a.ino() == b.ino()
}

/// Checks that when an overflow write fails, a tail snapshot previously
/// written at the same file number is not left on disk to be replayed after
/// the queue is reopened. The write fails for real: its temp file is deleted
/// while it is being written, so the final rename fails.
///
/// The test races the writer thread twice: the temp file must be deleted
/// before the write finishes, and file 1 must be loaded before the event
/// loop handles the failure. Both races are nearly always won because each
/// write is slow, but losing one is not a queue error, so the scenario is
/// then retried in a new queue.
#[cfg(unix)]
#[test]
fn failed_write_removes_stale_snapshot() {
    let _serial = serial();
    const ITEM_COUNT: usize = 49;
    const ITEM_SIZE: usize = 512 * 1024;
    const SNAP_INTERVAL: Duration = Duration::from_millis(200);
    const MAX_ATTEMPTS: usize = 10;

    // Large incompressible items make each gzip overflow write slow.
    let items = large_items(ITEM_COUNT, ITEM_SIZE, 2);

    // Runs the scenario once in a new queue directory. Returns false, after
    // closing the queue, if the test lost a race with the writer thread.
    let attempt = || -> bool {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let logs = LogBuf::default();
        let builder = Queue::builder(dir)
            .gzip(true)
            .max_mem_items(32)
            .max_item_size(ITEM_SIZE)
            .max_memory(64 * 1024 * 1024)
            .snapshot_interval(SNAP_INTERVAL)
            .logger(logs.dispatch(tracing::Level::INFO));
        let q = builder.clone().build().unwrap();
        let retry = |q: Queue, reason: &str| {
            println!("retrying: {reason}");
            q.close().unwrap();
            false
        };

        let (mut wrn, mut rdn) = (0, 0);
        let mut put = |q: &Queue, n: usize| {
            for _ in 0..n {
                q.put(items[wrn].clone()).unwrap();
                wrn += 1;
            }
        };
        let mut drain = |q: &Queue, n: usize| {
            let mut dst = Vec::new();
            q.drain(&mut dst, n).unwrap();
            for item in dst {
                assert!(item == items[rdn], "item {rdn} does not match");
                rdn += 1;
            }
            rdn
        };

        // Items 0-15 fill the head queue and 16-31 fill the tail queue. Item
        // 32 starts the write of items 16-31 to file 1, which succeeds.
        put(&q, 33);
        assert_eq!(q.stats().unwrap().files.len(), 1);

        // While idle, the queue snapshots the tail queue (item 32) to file 2.
        let snap_path = dir.join("cq-2.dat.gz");
        let mut waited = Duration::ZERO;
        while !snap_path.exists() {
            assert!(waited < Duration::from_secs(10), "expected tail snapshot");
            thread::sleep(Duration::from_millis(10));
            waited += Duration::from_millis(10);
        }
        // Let the snapshot finish, and see that it is not rewritten.
        thread::sleep(SNAP_INTERVAL);
        let snap_info = fs::metadata(&snap_path).expect("tail snapshot");

        // Items 33-47 fill the tail queue and item 48 starts the write of
        // items 32-47 to file 2. Delete its temp file as soon as it appears.
        // Once the delete succeeds, the write has not been renamed into place
        // and its final rename must fail, so the snapshot is checked only
        // before each delete.
        put(&q, 16);
        let prefix = "cq-2.dat.gz-";
        loop {
            let fi = fs::metadata(&snap_path)
                .expect("tail snapshot removed before the write of file 2 failed");
            if !same_file(&fi, &snap_info) {
                return retry(
                    q,
                    "write of file 2 finished before its temp file was deleted",
                );
            }
            let deleted = dir_names(dir)
                .iter()
                .filter(|name| name.starts_with(prefix))
                .any(|name| fs::remove_file(dir.join(name)).is_ok());
            if deleted {
                break;
            }
            thread::yield_now();
        }

        // Read the head queue and the first item of file 1. This loads and
        // removes file 1 without waiting for the write of file 2.
        drain(&q, 17);

        // Only the event loop handles the write result, and it logs the
        // failure before serving the next request. If the failure is not
        // logged yet, file 1 was loaded while file 2 was still queued, so the
        // failure leaves no queue files and the stale snapshot cleanup in
        // refill_head never runs for file 2. If it is logged, that cleanup
        // removes the snapshot when file 1 is loaded, and the test would pass
        // without checking write_complete.
        if logs.contents().contains("failed to write overflow file") {
            return retry(q, "write of file 2 failed before file 1 was loaded");
        }

        // Wait for the write of file 2 to fail. Its items return to the tail
        // queue.
        let stats = q.stats().unwrap();
        assert!(
            logs.contents().contains("failed to write overflow file"),
            "expected write of file 2 to fail"
        );
        assert_eq!((stats.files.len(), stats.tail_q_len), (0, 17), "{stats:?}");
        // Handling the failure removed the stale snapshot. Close would also
        // remove it, so check now that handling the failure did.
        assert!(
            !snap_path.exists(),
            "stale tail snapshot not removed after the write of file 2 failed"
        );

        // Read everything else, leaving the queue empty, and close it.
        let rdn = drain(&q, ITEM_COUNT);
        assert_eq!(rdn, wrn);
        q.close().unwrap();

        // After reopening, the queue must be empty and not replay any item.
        let q = builder.build().unwrap();
        let mut dst = Vec::new();
        let n = q.drain(&mut dst, ITEM_COUNT).unwrap();
        assert_eq!(n, 0, "reopened queue replayed {n} consumed items");
        q.close().unwrap();
        true
    };

    for _ in 0..MAX_ATTEMPTS {
        if attempt() {
            return;
        }
    }
    println!("skipped: lost a race with the writer thread in all {MAX_ATTEMPTS} attempts");
}

/// Checks that the queue logs to the given dispatcher, in a span that names
/// the queue. An error is logged, rather than a debug event such as
/// "starting", because tracing caches whether each event is enabled across
/// all dispatchers, and tests running at the same time use other levels.
#[test]
fn alternative_logger() {
    let _serial = serial();
    let logs = LogBuf::default();
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("my-test-queue");
    fs::create_dir(&dir).unwrap();
    fs::write(dir.join("cq-1.dat"), b"bad").unwrap();
    let q = make_queue(Queue::builder(&dir).logger(logs.dispatch(tracing::Level::DEBUG)));
    q.stats().unwrap(); // wait for the event loop to load the bad file
    drop(q);
    let log = logs.contents();
    assert!(log.contains("failed to load file"), "{log}");
    assert!(log.contains("name=my-test-queue"), "{log}");
    assert!(dir.join("cq-1.dat.bad").exists());
}

#[test]
fn logged_errors() {
    let _serial = serial();
    const MAX_MEM_ITEMS: usize = 32;
    let logs = LogBuf::default();
    let tmp = tempfile::tempdir().unwrap();
    let q = make_queue(
        Queue::builder(tmp.path())
            .logger(logs.dispatch(tracing::Level::INFO))
            .max_mem_items(MAX_MEM_ITEMS)
            .snapshot_interval(Duration::from_secs(1)),
    );

    put_n(&q, MAX_MEM_ITEMS + 1, 0);
    assert_eq!(
        q.stats().unwrap().files.len(),
        1,
        "should have overflow file"
    );

    // Create a directory with a file, so that removing a snapshot by that
    // name fails.
    let dir_name = q.dir().join("cq-2.dat");
    make_blocking_dir(&dir_name);

    let rdn = get_n(&q, MAX_MEM_ITEMS / 2, 0);
    let rdn = get_n(&q, 1, rdn);

    let log = logs.contents();
    assert!(log.contains("failed to remove snapshot"), "{log}");
    assert!(log.contains("cq-2.dat: Directory not empty"), "{log}");

    assert_eq!(get_all(&q, rdn), MAX_MEM_ITEMS + 1);
    fs::remove_dir_all(&dir_name).unwrap();
}

/// Checks that failed idle snapshots are logged.
#[test]
fn snapshot_errors_logged() {
    let _serial = serial();
    const SNAP_INTERVAL: Duration = Duration::from_millis(200);
    const MAX_MEM_ITEMS: usize = 32;
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let logs = LogBuf::default();
    let q = make_queue(
        Queue::builder(dir)
            .max_mem_items(MAX_MEM_ITEMS)
            .snapshot_interval(SNAP_INTERVAL)
            .logger(logs.dispatch(tracing::Level::INFO)),
    );
    put_n(&q, MAX_MEM_ITEMS + MAX_MEM_ITEMS / 2, 0);
    q.stats().unwrap(); // wait for overflow write to finish

    // Directories that hold a file make writing the snapshots fail. The tail
    // queue is full and an overflow file exists, so the tail queue is
    // written as overflow file 2, and the head queue as snapshot file 0.
    let dir1 = dir.join("cq-1.dat");
    fs::remove_file(&dir1).unwrap();
    make_blocking_dir(&dir1);
    let dir2 = dir.join("cq-2.dat");
    make_blocking_dir(&dir2);
    let dir0 = dir.join("cq-0.dat");
    make_blocking_dir(&dir0);

    // The tail queue is saved first, then the snapshot, in one tick.
    wait_for("snapshot errors to be logged", || {
        logs.contents().contains("failed to save snapshot to file")
    });
    let log = logs.contents();
    assert!(log.contains("failed to save tail queue to file"), "{log}");

    for d in [dir0, dir1, dir2] {
        fs::remove_dir_all(d).unwrap();
    }
}
