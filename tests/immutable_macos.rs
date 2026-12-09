//! Tests that make a queue file immutable, so that removing it fails while
//! other files in the same directory are unaffected. They need the user
//! immutable file flag, which the file owner can set and clear on macOS.
#![cfg(target_os = "macos")]

mod common;

use std::path::Path;
use std::process::Command;
use std::thread;
use std::time::Duration;

use cascadeq::Queue;
use common::*;

/// Sets (`uchg`) or clears (`nouchg`) the user immutable flag of path.
fn chflags(flag: &str, path: &Path) {
    let status = Command::new("chflags")
        .arg(flag)
        .arg(path)
        .status()
        .expect("run chflags");
    assert!(status.success(), "chflags {flag} {} failed", path.display());
}

/// Clears the immutable flag when dropped, so that the temp directory can be
/// removed even if the test fails.
struct Mutable<'a>(&'a Path);

impl Drop for Mutable<'_> {
    fn drop(&mut self) {
        let _ = Command::new("chflags").arg("nouchg").arg(self.0).status();
    }
}

/// Checks that a stale tail snapshot is not replayed after the queue is
/// reopened when its removal fails while the queue is running, and that
/// close removes it. The removal fails for real: the snapshot is made
/// immutable while the last overflow file is consumed, which is when the
/// queue removes the snapshot because file numbering resets.
#[test]
fn stale_snapshot_removed_at_close() {
    stale_snapshot_removed(false);
}

/// Like `stale_snapshot_removed_at_close`, but checks that clear removes the
/// stale tail snapshot.
#[test]
fn stale_snapshot_removed_by_clear() {
    stale_snapshot_removed(true);
}

fn stale_snapshot_removed(use_clear: bool) {
    const SNAP_INTERVAL: Duration = Duration::from_millis(200);
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let builder = Queue::builder(dir)
        .max_mem_items(32)
        .snapshot_interval(SNAP_INTERVAL);
    let q = builder.clone().build().unwrap();

    // Items 0-15 fill the head queue and 16-31 fill the tail queue. Item 32
    // starts the write of items 16-31 to file 1.
    let wrn = put_n(&q, 33, 0);
    assert_eq!(q.stats().unwrap().files.len(), 1);

    // While idle, the queue snapshots the tail queue (item 32) to file 2.
    let snap_path = dir.join("cq-2.dat");
    let mut waited = Duration::ZERO;
    while !snap_path.exists() {
        assert!(waited < Duration::from_secs(10), "expected tail snapshot");
        thread::sleep(Duration::from_millis(10));
        waited += Duration::from_millis(10);
    }
    // Let the snapshot finish before making the file immutable.
    thread::sleep(SNAP_INTERVAL);

    chflags("uchg", &snap_path);
    let _mutable = Mutable(&snap_path);

    // Read all items. Consuming file 1 resets file numbering, and removing
    // the snapshot fails, so it is left on disk with item 32, which is also
    // read.
    assert_eq!(get_all(&q, 0), wrn);
    assert!(snap_path.exists(), "expected stale tail snapshot to remain");

    // Once the snapshot can be removed, closing or clearing the queue
    // removes it.
    chflags("nouchg", &snap_path);
    if use_clear {
        q.clear().unwrap();
        assert!(
            !snap_path.exists(),
            "expected clear to remove stale tail snapshot"
        );
    }
    q.close().unwrap();

    // After reopening, the queue must be empty and not replay item 32.
    let q = builder.build().unwrap();
    let mut dst = Vec::new();
    let n = q.drain(&mut dst, wrn).unwrap();
    assert_eq!(n, 0, "reopened queue replayed {n} consumed items: {dst:?}");
    q.close().unwrap();
}
