mod common;

use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::Path;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use cascadeq::crossbeam_channel::{TryRecvError, after, select};
use cascadeq::{BAD_FILE_EXT, DEFAULT_MAX_ITEM_SIZE, Error, Queue, Stats};
use common::*;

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

#[test]
fn bad_save_dir() {
    let err = Queue::new("").unwrap_err();
    assert!(matches!(err, Error::DirNotSpecified), "{err}");

    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("somefile");
    fs::write(&file, b"").unwrap();
    let err = Queue::new(&file).unwrap_err();
    assert!(matches!(err, Error::NotADirectory(_)), "{err}");

    let q = Queue::new(tmp.path().join("not-a-dir")).unwrap();
    assert!(q.dir().is_dir(), "expected {} to exist", q.dir().display());
    q.close().unwrap();

    let err = Queue::new(tmp.path().join("no-such-dir").join("my-queue")).unwrap_err();
    assert_eq!(err.io_kind(), Some(ErrorKind::NotFound), "{err}");
    assert!(
        chain(&err)
            .to_lowercase()
            .contains("no such file or directory"),
        "{err}"
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let wr_only_dir = tmp.path().join("wronly");
        fs::create_dir(&wr_only_dir).unwrap();
        fs::set_permissions(&wr_only_dir, fs::Permissions::from_mode(0o300)).unwrap();
        let err = Queue::new(&wr_only_dir).unwrap_err();
        assert_eq!(err.io_kind(), Some(ErrorKind::PermissionDenied), "{err}");
        assert!(
            chain(&err).to_lowercase().contains("permission denied"),
            "{err}"
        );
    }
}

/// The directory path is used as given, without cleaning it or expanding a
/// leading "~".
#[test]
fn dir_used_as_given() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join(".").join("~");
    let q = Queue::new(&dir).unwrap();
    assert_eq!(q.dir().as_os_str(), dir.as_os_str());
    assert_eq!(q.name(), "~");
    assert!(tmp.path().join("~").is_dir());
    q.close().unwrap();
}

#[test]
fn async_write_read_wait() {
    let tmp = tempfile::tempdir().unwrap();
    let q = make_queue(Queue::builder(tmp.path()).max_mem_items(32));

    // Each round overflows to disk and then reads immediately, so reading
    // must wait for the asynchronous write of the last file to finish.
    let (mut wrn, mut rdn) = (0, 0);
    let mut dst = Vec::new();
    for i in 0..50 {
        wrn = put_n(&q, 48 + i, wrn);
        if i % 2 == 0 {
            rdn = get_all(&q, rdn);
        } else {
            loop {
                dst.clear();
                if q.drain(&mut dst, 7).unwrap() == 0 {
                    break;
                }
                for data in &dst {
                    assert_eq!(String::from_utf8_lossy(data), msg(rdn));
                    rdn += 1;
                }
            }
        }
        assert_eq!(rdn, wrn, "round {i}");
    }
    assert_empty(&q.stats().unwrap());
}

#[test]
fn async_write_failure_recovery() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("recover");
    let q = make_queue(Queue::builder(&dir).max_mem_items(32));
    fs::remove_dir(&dir).unwrap();

    // Fill memory, then put one more item to start an overflow write that
    // fails.
    let mut wrn = put_n(&q, 33, 0);
    let stats = q.stats().unwrap();
    assert_eq!((stats.tail_q_len, stats.files.len()), (17, 0), "{stats:?}");

    // Restore the directory. The next flush retries the failed write, which
    // now succeeds.
    fs::create_dir(&dir).unwrap();
    wrn = put_n(&q, 1, wrn);
    let stats = q.stats().unwrap();
    assert_eq!((stats.tail_q_len, stats.files.len()), (1, 1), "{stats:?}");

    // Subsequent overflow writes are asynchronous again.
    wrn = put_n(&q, 16, wrn);
    assert_eq!(q.stats().unwrap().files.len(), 2);

    // All items are read back in order.
    assert_eq!(get_all(&q, 0), wrn);
}

#[test]
fn disappearing_overflow_dir() {
    let tmp = tempfile::tempdir().unwrap();

    // Save directory removed after startup.
    let disappear_dir = tmp.path().join("disappear");
    let q = Queue::builder(&disappear_dir)
        .max_mem_items(32)
        .build()
        .unwrap();
    fs::remove_dir(&disappear_dir).unwrap();
    put_n(&q, 32, 0); // fill memory
    // This put starts an asynchronous overflow write, which fails. The items
    // are kept in memory, so the put succeeds.
    q.put("hello").unwrap();
    // Wait for the failed write. Its items are returned to the tail queue,
    // leaving it over-full.
    let stats = q.stats().unwrap();
    assert_eq!((stats.tail_q_len, stats.files.len()), (17, 0), "{stats:?}");
    // This put retries the failed write synchronously, which fails and is
    // reported.
    let err = q.put("world").unwrap_err();
    assert!(matches!(err, Error::WriteFailed(_)), "{err}");
    assert!(q.close().is_err());

    // Save directory removed between save and load.
    let disappear_dir = tmp.path().join("disappear2");
    let q = Queue::builder(&disappear_dir)
        .max_mem_items(32)
        .build()
        .unwrap();
    put_n(&q, 55, 0); // write multiple files
    q.close().unwrap();
    let q = Queue::builder(&disappear_dir)
        .max_mem_items(32)
        .build()
        .unwrap();

    // Stats waits for the event loop to load the head file.
    assert_eq!(q.stats().unwrap().files.len(), 3);

    fs::remove_dir_all(&disappear_dir).unwrap();

    get_n(&q, 16, 0); // trigger reading next file
    select! {
        recv(q.out()) -> _ => panic!("should not have read more items"),
        recv(q.empty()) -> _ => {}
        recv(after(Duration::from_secs(1))) -> _ => panic!("timed out waiting for data or empty"),
    }
    // The queue is empty, so close has nothing to write, and the directory
    // being gone is not an error.
    q.close().unwrap();
}

#[test]
fn bad_size_limits() {
    let tmp = tempfile::tempdir().unwrap();
    let err = Queue::builder(tmp.path())
        .min_item_size(10)
        .max_item_size(2)
        .build()
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("minimum item size must be less than maximum"),
        "{err}"
    );

    let err = Queue::builder(tmp.path())
        .min_item_size(64)
        .max_memory(63)
        .build()
        .unwrap_err();
    assert!(
        err.to_string().contains("too small for minimum item size"),
        "{err}"
    );

    // Zero is rejected, not ignored.
    let zero_options = [
        Queue::builder(tmp.path()).max_memory(0),
        Queue::builder(tmp.path()).max_mem_items(0),
        Queue::builder(tmp.path()).max_item_size(0),
        Queue::builder(tmp.path()).snapshot_interval(Duration::ZERO),
    ];
    for b in zero_options {
        let err = b.build().unwrap_err();
        assert!(matches!(err, Error::InvalidConfig(_)), "{err}");
        assert!(
            err.to_string().contains("zero") || err.to_string().contains("between 1"),
            "{err}"
        );
    }
}

#[test]
fn bad_file_names() {
    let tmp = tempfile::tempdir().unwrap();
    for name in ["somefile", "somefile.dat", "cq-somefile.dat"] {
        fs::write(tmp.path().join(name), b"").unwrap();
    }
    let q = make_queue(Queue::builder(tmp.path()));
    assert!(q.stats().unwrap().files.is_empty());
}

/// Checks that creating a queue removes the temp files left by atomic queue
/// file writes that were interrupted, such as when the process is killed,
/// and leaves all other files alone.
#[test]
fn remove_orphaned_temp_files() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let orphans = [
        "cq-1.dat-3141592653",
        "cq-0.dat-42",
        "cq-2.dat.gz-987654",
        "cq-a.dat-1",
    ];
    let mut keep = vec![
        "cq-1.dat.bad",
        "cq-1.dat.bad.2",
        "cq-1.dat-tmp",
        "cq-1.dat-",
        "cq-.dat-1",
        "cq-x.dat-1",
        "other.dat-1",
        "cq-1.txt-1",
        "somefile-1",
    ];
    for name in orphans.iter().chain(&keep) {
        fs::write(dir.join(name), b"").unwrap();
    }

    let q = make_queue(Queue::builder(dir));
    let stats = q.stats().unwrap();
    assert!(stats.files.is_empty(), "{:?}", stats.files);

    keep.sort();
    assert_eq!(dir_names(dir), keep);
}

#[test]
fn unwritable_file() {
    const MAX_MEM_ITEMS: usize = 32;
    let tmp = tempfile::tempdir().unwrap();
    let q = make_queue(Queue::builder(tmp.path()).max_mem_items(MAX_MEM_ITEMS));

    let name = q.dir().join("cq-1.dat");
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o400);
    let _block_file = opts.open(&name).unwrap();

    // Check that the opened file is replaced when the queue is saved to disk.
    let wrn = put_n(&q, MAX_MEM_ITEMS + 1, 0);
    assert_eq!(get_all(&q, 0), wrn, "did not read all items from queue");
}

#[test]
fn basic_operation() {
    const QNAME: &str = "my-queue";
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join(QNAME);
    let q = Queue::builder(&dir)
        .min_item_size(2)
        .max_item_size(10)
        .build()
        .unwrap();

    assert_eq!(q.name(), QNAME);
    assert_eq!(q.dir(), dir);

    // An empty queue starts with the empty signal.
    q.empty()
        .recv_timeout(Duration::from_millis(100))
        .expect("initially empty queue did not signal it is empty");

    // Check item size limits.
    let err = q.put("this message is too large").unwrap_err();
    assert!(
        matches!(err, Error::InvalidItemSize { size: 25, .. }),
        "{err}"
    );
    let err = q.put("X").unwrap_err();
    assert!(
        matches!(err, Error::InvalidItemSize { size: 1, .. }),
        "{err}"
    );

    let msgs = ["apple", "banana", "cherry"];
    for m in msgs {
        q.put(m).unwrap();
    }

    let mut count = 0;
    loop {
        select! {
            recv(q.out()) -> data => {
                assert_eq!(data.unwrap(), msgs[count].as_bytes());
                count += 1;
            }
            recv(q.empty()) -> _ => break,
        }
    }
    assert_eq!(count, msgs.len(), "did not get all expected items");

    assert_eq!(
        q.done().try_recv(),
        Err(TryRecvError::Empty),
        "should not be done"
    );
    q.close().unwrap();
    assert_eq!(
        q.done().try_recv(),
        Err(TryRecvError::Disconnected),
        "should be done"
    );
    assert!(q.out().recv().is_err(), "out should be disconnected");

    assert!(matches!(q.put(msgs[0]), Err(Error::Closed)));
    assert!(matches!(q.clear(), Err(Error::Closed)));
    // Close is idempotent.
    q.close().unwrap();

    assert!(matches!(q.stats(), Err(Error::Closed)));
    let mut dst = Vec::new();
    assert!(matches!(q.drain(&mut dst, 1), Err(Error::Closed)));
}

/// Exercises put from many threads at once. Each caller must receive its own
/// result, and every enqueued item must come back out exactly once.
#[test]
fn concurrent_put() {
    const WRITERS: usize = 8;
    const PER_WRITER: usize = 250;
    const MAX_MEM_ITEMS: usize = 256; // small enough to force overflow to disk
    let total = WRITERS * PER_WRITER;

    let tmp = tempfile::tempdir().unwrap();
    let q = Arc::new(
        Queue::builder(tmp.path())
            .max_mem_items(MAX_MEM_ITEMS)
            .build()
            .unwrap(),
    );

    thread::scope(|s| {
        for w in 0..WRITERS {
            let q = &q;
            s.spawn(move || {
                for i in 0..PER_WRITER {
                    q.put(format!("{w:02}-{i:05}")).unwrap();
                }
            });
        }
    });

    let mut seen = HashSet::with_capacity(total);
    while seen.len() < total {
        let item = q
            .out()
            .recv_timeout(Duration::from_secs(10))
            .unwrap_or_else(|_| panic!("timed out: read {} of {total} items", seen.len()));
        let s = String::from_utf8(item).unwrap();
        assert!(seen.insert(s.clone()), "item {s:?} returned more than once");
    }
    q.close().unwrap();
}

#[test]
fn put_batch() {
    const MAX_MEM_ITEMS: usize = 32;
    let tmp = tempfile::tempdir().unwrap();
    let q = make_queue(Queue::builder(tmp.path()).max_mem_items(MAX_MEM_ITEMS));

    // An empty batch is a no-op.
    q.put_batch(Vec::<Vec<u8>>::new()).unwrap();
    q.put_batch([] as [&str; 0]).unwrap();

    q.put_batch(["hello"]).unwrap();
    let mut count = 0;
    loop {
        select! {
            recv(q.out()) -> got => {
                count += 1;
                assert_eq!(count, 1, "got more than 1 item");
                assert_eq!(got.unwrap(), b"hello");
            }
            recv(q.empty()) -> _ => break,
        }
    }

    // Basic ordering guarantee.
    let batch = ["alpha", "beta", "gamma"];
    q.put_batch(batch).unwrap();
    for want in batch {
        assert_eq!(q.out().recv().unwrap(), want.as_bytes());
    }

    // Error on invalid item mid-batch: items before it are enqueued, and
    // items after it are not.
    let oversized = vec![0u8; DEFAULT_MAX_ITEM_SIZE + 1];
    let err = q
        .put_batch([b"ok1".to_vec(), oversized, b"ok2".to_vec()])
        .unwrap_err();
    assert!(matches!(err, Error::InvalidItemSize { .. }), "{err}");
    assert_eq!(q.out().recv().unwrap(), b"ok1");
    select! {
        recv(q.out()) -> _ => panic!("ok2 should not have been enqueued after error"),
        recv(q.empty()) -> _ => {}
    }

    // A batch that overflows to disk preserves order.
    let overflow: Vec<String> = (0..=MAX_MEM_ITEMS).map(msg).collect();
    q.put_batch(overflow.clone()).unwrap();
    assert!(
        !q.stats().unwrap().files.is_empty(),
        "expected at least one overflow file"
    );
    for want in &overflow {
        assert_eq!(q.out().recv().unwrap(), want.as_bytes());
    }

    // Closed error after close.
    let tmp2 = tempfile::tempdir().unwrap();
    let q2 = Queue::new(tmp2.path()).unwrap();
    q2.close().unwrap();
    assert!(matches!(q2.put_batch(["x", "y"]), Err(Error::Closed)));
}

#[test]
fn drain() {
    const MAX_MEM_ITEMS: usize = 32;
    const MAX_Q: usize = MAX_MEM_ITEMS / 2; // items per half-queue

    let tmp = tempfile::tempdir().unwrap();
    let q = make_queue(Queue::builder(tmp.path()).max_mem_items(MAX_MEM_ITEMS));
    let mut dst = Vec::new();

    // Drain on an empty queue returns 0.
    assert_eq!(q.drain(&mut dst, 4).unwrap(), 0);

    // Drain with max 0 returns 0 and does not consume items.
    q.put("probe").unwrap();
    assert_eq!(q.drain(&mut dst, 0).unwrap(), 0);
    assert_eq!(q.out().recv().unwrap(), b"probe");

    // Drain takes up to max items and preserves order.
    put_n(&q, 6, 0);
    assert_eq!(q.drain(&mut dst, 4).unwrap(), 4);
    for (i, got) in dst.iter().enumerate() {
        assert_eq!(String::from_utf8_lossy(got), msg(i));
    }
    // Items are appended to dst. 2 remain.
    assert_eq!(q.drain(&mut dst, 4).unwrap(), 2);
    assert_eq!(dst.len(), 6);
    assert_eq!(dst[5], msg(5).as_bytes());

    // After drain, out still works.
    put_n(&q, 3, 0);
    assert_eq!(q.out().recv().unwrap(), msg(0).as_bytes());
    dst.clear();
    q.drain(&mut dst, 8).unwrap(); // drain the rest

    // Drain triggers tail to head promotion. Items 0-15 fill the head queue,
    // and item 16 goes to the tail queue.
    put_n(&q, MAX_Q + 1, 0);
    dst.clear();
    assert_eq!(q.drain(&mut dst, MAX_Q).unwrap(), MAX_Q);
    // The next drain must find the tail queue item.
    dst.clear();
    assert_eq!(q.drain(&mut dst, 4).unwrap(), 1);
    assert_eq!(dst[0], msg(MAX_Q).as_bytes());

    q.clear().unwrap();

    // Drain triggers loading a file. 33 items: head=0-15, file 1=16-31,
    // tail=32.
    put_n(&q, MAX_MEM_ITEMS + 1, 0);
    assert_eq!(q.stats().unwrap().files.len(), 1);
    // Drain the head queue (0-15). This loads file 1 into the head queue.
    dst.clear();
    assert_eq!(q.drain(&mut dst, MAX_Q).unwrap(), MAX_Q);
    // Drain the items loaded from file 1 (16-31).
    dst.clear();
    assert_eq!(q.drain(&mut dst, MAX_Q).unwrap(), MAX_Q);
    for (i, got) in dst.iter().enumerate() {
        assert_eq!(String::from_utf8_lossy(got), msg(MAX_Q + i));
    }
    // 1 item remains (item 32 from the tail queue).
    dst.clear();
    assert_eq!(q.drain(&mut dst, 4).unwrap(), 1);

    // Drain returns Closed after close.
    let tmp2 = tempfile::tempdir().unwrap();
    let q2 = Queue::new(tmp2.path()).unwrap();
    q2.put("x").unwrap();
    q2.close().unwrap();
    assert!(matches!(q2.drain(&mut dst, 4), Err(Error::Closed)));
}

#[test]
fn clear() {
    const MAX_MEM_ITEMS: usize = 32;
    let tmp = tempfile::tempdir().unwrap();
    let q = make_queue(
        Queue::builder(tmp.path())
            .max_mem_items(MAX_MEM_ITEMS)
            .snapshot_interval(Duration::from_millis(100)),
    );

    put_n(&q, 65, 0);
    let stats = q.stats().unwrap();
    assert!(!stats.files.is_empty(), "should have overflow files");
    assert!(stats.head_q_len != 0, "should have items in head queue");

    // Wait for an idle snapshot, so that clear must remove snapshot files
    // too. The tail snapshot is written after the head snapshot.
    let tail_snap = q.dir().join(format!("cq-{:x}.dat", stats.files.len() + 1));
    wait_for("idle snapshot", || tail_snap.exists());

    q.clear().unwrap();
    select! {
        recv(q.out()) -> _ => panic!("cleared queue should have no output"),
        recv(after(Duration::from_secs(1))) -> _ => panic!("timed out waiting for empty signal after clearing queue"),
        recv(q.empty()) -> _ => {}
    }
    assert_eq!(dir_names(q.dir()), Vec::<String>::new());
    assert_empty(&q.stats().unwrap());

    // Create directories with a file, so that removing the files by those
    // names fails. The one for cq-2.dat is made first, because an idle
    // snapshot can write a tail snapshot there at any time after the puts.
    let dir2 = q.dir().join("cq-2.dat");
    make_blocking_dir(&dir2);
    put_n(&q, 33, 0);
    assert_eq!(q.stats().unwrap().files.len(), 1);
    let dir1 = q.dir().join("cq-1.dat");
    fs::remove_file(&dir1).unwrap();
    make_blocking_dir(&dir1);

    let err = chain(&q.clear().unwrap_err());
    assert!(err.contains("cq-1.dat: Directory not empty"), "{err}");
    assert!(err.contains("cq-2.dat: Directory not empty"), "{err}");

    fs::remove_dir_all(&dir1).unwrap();
    fs::remove_dir_all(&dir2).unwrap();
}

#[test]
fn order_across_save() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let msgs = [
        "apple",
        "avocado",
        "banana",
        "blueberry",
        "cherry",
        "coconut",
    ];

    for chunk in msgs[..4].chunks(2) {
        let q = Queue::new(dir).unwrap();
        for m in chunk {
            q.put(*m).unwrap();
        }
        q.close().unwrap();
    }

    let q = make_queue(Queue::builder(dir));
    for m in &msgs[4..] {
        q.put(*m).unwrap();
    }

    let mut count = 0;
    loop {
        select! {
            recv(q.out()) -> data => {
                assert_eq!(data.unwrap(), msgs[count].as_bytes());
                count += 1;
            }
            recv(q.empty()) -> _ => break,
        }
    }
    assert_eq!(count, msgs.len(), "did not get all expected items");
}

#[test]
fn gzip_on_off_across_save() {
    const MAX_MEM_ITEMS: usize = 32;
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let open = |gzip: bool| {
        Queue::builder(dir)
            .max_mem_items(MAX_MEM_ITEMS)
            .gzip(gzip)
            .build()
            .unwrap()
    };

    let mut wrn = 0;
    for gzip in [false, true, false] {
        let q = open(gzip);
        wrn = put_n(&q, 50, wrn);
        q.close().unwrap();
    }

    // Read both gzip and non-gzip files with gzip on.
    let q = open(true);
    wrn = put_n(&q, 50, wrn);
    let rdn = get_all(&q, 0);
    assert_eq!(rdn, wrn);
    wrn = put_n(&q, 50, wrn);
    q.close().unwrap();

    // Read both gzip and non-gzip files with gzip off.
    let q = open(false);
    wrn = put_n(&q, 50, wrn);
    assert_eq!(get_all(&q, rdn), wrn);
    q.close().unwrap();
}

fn gzip_file(first: usize, last: usize) -> Vec<u8> {
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    for i in first..=last {
        let item = msg(i);
        enc.write_all(&(item.len() as u32).to_be_bytes()).unwrap();
        enc.write_all(item.as_bytes()).unwrap();
    }
    enc.finish().unwrap()
}

/// Reads valid gzip queue files between ones that fail to read, one with an
/// invalid gzip header and one truncated after its header.
#[test]
fn corrupt_gzip_files() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let files: [(&str, Vec<u8>); 5] = [
        ("cq-1.dat.gz", gzip_file(0, 9)),
        ("cq-2.dat.gz", b"this is not gzip data".to_vec()),
        ("cq-3.dat.gz", gzip_file(10, 19)),
        ("cq-4.dat.gz", gzip_file(100, 109)[..10].to_vec()), // gzip header only
        ("cq-5.dat.gz", gzip_file(20, 29)),
    ];
    for (name, data) in &files {
        fs::write(dir.join(name), data).unwrap();
    }

    let q = make_queue(Queue::builder(dir).gzip(true));
    assert_eq!(get_all(&q, 0), 30);
    for name in ["cq-2.dat.gz.bad", "cq-4.dat.gz.bad"] {
        assert!(dir.join(name).exists(), "expected bad file {name}");
    }
}

/// Writes and reads many overflow files, with and without gzip, so that the
/// buffers and gzip state used for queue files are reused many times. Items
/// vary in size so that they cross buffer boundaries.
#[test]
fn reused_file_buffers() {
    const ITEM_COUNT: usize = 500;
    thread::scope(|s| {
        for gzip in [false, true] {
            s.spawn(move || {
                let mut rng = Rng::new(gzip as u64);
                let items: Vec<Vec<u8>> = (0..ITEM_COUNT)
                    .map(|n| {
                        let mut item: Vec<u8> = (0..1 + rng.below(10000))
                            .map(|_| rng.below(16) as u8)
                            .collect();
                        let tag = format!("{}:{n:06}", gzip as u8);
                        let len = tag.len().min(item.len());
                        item[..len].copy_from_slice(&tag.as_bytes()[..len]);
                        item
                    })
                    .collect();

                let tmp = tempfile::tempdir().unwrap();
                let q = make_queue(Queue::builder(tmp.path()).gzip(gzip).max_mem_items(32));
                for item in &items {
                    q.put(item.clone()).unwrap();
                }
                for (n, want) in items.iter().enumerate() {
                    assert!(q.out().recv().unwrap() == *want, "item {n} does not match");
                }
            });
        }
    });
}

#[test]
fn clear_after_gzip_toggle() {
    const MAX_MEM_ITEMS: usize = 32;
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();

    // Leave non-gzip overflow and snapshot files on disk.
    let q = Queue::builder(dir)
        .max_mem_items(MAX_MEM_ITEMS)
        .build()
        .unwrap();
    put_n(&q, 64, 1000);
    q.close().unwrap();

    // Clear with gzip on must remove the non-gzip files too.
    let q = Queue::builder(dir)
        .max_mem_items(MAX_MEM_ITEMS)
        .gzip(true)
        .build()
        .unwrap();
    q.clear().unwrap();
    assert_eq!(
        dir_names(dir),
        Vec::<String>::new(),
        "files left after clear"
    );

    // Overflow files written after the clear reuse the old file numbers.
    // Only the new items may be read after reopening.
    let wrn = put_n(&q, 33, 0);
    q.close().unwrap();
    let q = make_queue(Queue::builder(dir).max_mem_items(MAX_MEM_ITEMS).gzip(true));
    assert_eq!(get_all(&q, 0), wrn);
}

#[test]
fn change_size_across_save() {
    const SMALL_LIMIT: usize = 32;
    const BIG_LIMIT: usize = 256;
    const MSG_COUNT: usize = 1024;
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();

    let read_all = |q: &Queue| {
        let mut count = 0;
        loop {
            select! {
                recv(q.out()) -> data => {
                    assert_eq!(data.unwrap(), format!("{count:04}").as_bytes());
                    count += 1;
                }
                recv(q.empty()) -> _ => break,
            }
        }
        assert_eq!(count, MSG_COUNT, "did not get all expected items");
    };

    // Save to small files, then read into a larger memory queue.
    let q = Queue::builder(dir)
        .max_mem_items(SMALL_LIMIT)
        .build()
        .unwrap();
    for i in 0..MSG_COUNT {
        q.put(format!("{i:04}")).unwrap();
    }
    q.close().unwrap();

    let q = Queue::builder(dir)
        .max_mem_items(BIG_LIMIT)
        .build()
        .unwrap();
    read_all(&q);

    // Save to large files, then read into a small memory queue.
    for i in 0..MSG_COUNT {
        q.put(format!("{i:04}")).unwrap();
    }
    q.close().unwrap();

    let q = make_queue(Queue::builder(dir).max_mem_items(SMALL_LIMIT));
    read_all(&q);

    q.clear().unwrap();
    assert_empty(&q.stats().unwrap());
}

#[test]
fn all_io_loop() {
    const MAX_MEM_ITEMS: usize = 32;
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let q = Queue::builder(dir)
        .max_mem_items(MAX_MEM_ITEMS)
        .build()
        .unwrap();

    let stats = q.stats().unwrap();
    assert_eq!(stats.max_q_len, MAX_MEM_ITEMS / 2);
    assert_empty(&stats);

    let (mut rdn, mut wrn) = (0, 0);

    wrn = put_n(&q, 16, wrn);
    let stats = q.stats().unwrap();
    assert_eq!(
        stats.head_q_len, stats.max_q_len,
        "head queue should be full"
    );

    wrn = put_n(&q, 8, wrn);
    let stats = q.stats().unwrap();
    assert_eq!((stats.head_q_len, stats.tail_q_len), (16, 8));

    rdn = get_n(&q, 4, rdn);
    let stats = q.stats().unwrap();
    assert_eq!((stats.head_q_len, stats.tail_q_len), (12, 8));

    wrn = put_n(&q, 8, wrn);
    let stats = q.stats().unwrap();
    assert_eq!(
        stats.tail_q_len, stats.max_q_len,
        "tail queue should be full"
    );
    assert_eq!(stats.head_q_len, 12);

    // Shifts 4 items from the tail queue to the head queue.
    wrn = put_n(&q, 1, wrn);
    let stats = q.stats().unwrap();
    assert_eq!(
        stats.head_q_len, stats.max_q_len,
        "head queue should be full"
    );
    assert_eq!(stats.tail_q_len, 13);

    rdn = get_n(&q, 15, rdn);
    assert_eq!(q.stats().unwrap().head_q_len, 1);

    // Emptying the head queue swaps it with the tail queue.
    rdn = get_n(&q, 1, rdn);
    let stats = q.stats().unwrap();
    assert_eq!(stats.head_q_len, 13);
    assert_eq!((stats.tail_q_len, stats.tail_q_bytes), (0, 0));

    wrn = put_n(&q, 3, wrn);
    let stats = q.stats().unwrap();
    assert_eq!(
        stats.head_q_len, stats.max_q_len,
        "head queue should be full"
    );
    assert_eq!(stats.tail_q_len, 0);

    wrn = put_n(&q, 16, wrn);
    let stats = q.stats().unwrap();
    assert_eq!(
        stats.tail_q_len, stats.max_q_len,
        "tail queue should be full"
    );

    // One more item makes the tail queue save to a file.
    wrn = put_n(&q, 1, wrn);
    let stats = q.stats().unwrap();
    assert_eq!(stats.files.len(), 1);
    assert_eq!(stats.tail_q_len, 1);

    // Emptying the head queue loads it from the file.
    rdn = get_n(&q, 16, rdn);
    let stats = q.stats().unwrap();
    assert_eq!(
        stats.head_q_len, stats.max_q_len,
        "head queue should be full"
    );
    assert_eq!(stats.tail_q_len, 1);
    assert_eq!(stats.files.len(), 0);

    // 32 more items save 2 files.
    put_n(&q, 32, wrn);
    let stats = q.stats().unwrap();
    assert_eq!(stats.files.len(), 2);
    assert_eq!(stats.tail_q_len, 1);
    assert_eq!(
        stats.head_q_len, stats.max_q_len,
        "head queue should be full"
    );

    q.clear().unwrap();
    assert_empty(&q.stats().unwrap());
    wrn = rdn;

    wrn = put_n(&q, 20, wrn);
    let stats = q.stats().unwrap();
    assert_eq!(
        stats.head_q_len, stats.max_q_len,
        "head queue should be full"
    );
    assert_eq!(stats.tail_q_len, 4);

    q.close().unwrap();
    assert_eq!(dir_names(dir).len(), 2, "expected 2 snapshot files");

    let q = make_queue(Queue::builder(dir).max_mem_items(MAX_MEM_ITEMS));
    let stats = q.stats().unwrap();
    assert_eq!(stats.files.len(), 1);
    assert_eq!(
        stats.head_q_len, stats.max_q_len,
        "head queue should be full"
    );

    rdn = get_n(&q, 20, rdn);
    let stats = q.stats().unwrap();
    assert_eq!(
        (stats.head_q_len, stats.tail_q_len, stats.files.len()),
        (0, 0, 0)
    );

    // Write 50 items, then read until empty.
    let rdn_before = rdn;
    put_n(&q, 50, wrn);
    rdn = get_all(&q, rdn);
    assert_eq!(rdn, rdn_before + 50);
    assert_empty(&q.stats().unwrap());
}

#[test]
fn missing_and_empty_files() {
    const MAX_MEM_ITEMS: usize = 32;
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();

    let q = Queue::builder(dir)
        .max_mem_items(MAX_MEM_ITEMS)
        .build()
        .unwrap();
    let wrn = put_n(&q, 129, 0);
    let stats = q.stats().unwrap();
    q.close().unwrap();

    // Stats was taken before close, so it is missing file 0. This deletes
    // file 3 and truncates file 4, leaving files 0, 1, 2, 6, 7 with data.
    fs::remove_file(dir.join(&stats.files[2])).unwrap();
    fs::File::create(dir.join(&stats.files[3])).unwrap();

    let name = dir.join(&stats.files[4]);
    fs::remove_file(&name).unwrap();
    fs::create_dir(&name).unwrap();
    let err = Queue::new(dir).unwrap_err();
    assert!(matches!(err, Error::IsDirectory(_)), "{err}");
    fs::remove_dir(&name).unwrap();

    let q = make_queue(Queue::builder(dir).max_mem_items(MAX_MEM_ITEMS));

    // Read 48 items, loading from files 0, 1, 2.
    get_n(&q, 48, 0);
    // Items 48-63 were removed in file 3, 64-79 in file 4, and 80-95 in
    // file 5. The next item to read is 96.
    let mut rdn = 96;
    // The truncated file was removed when the head queue emptied.
    assert_eq!(q.stats().unwrap().files.len(), 2);

    rdn = get_n(&q, 33, rdn);
    let stats = q.stats().unwrap();
    assert_eq!(
        (stats.head_q_len, stats.tail_q_len, stats.files.len()),
        (0, 0, 0)
    );

    put_n(&q, 129, wrn);
    let stats = q.stats().unwrap();
    let base = name.file_name().unwrap().to_str().unwrap();
    assert!(
        stats.files.iter().any(|f| f == base),
        "files should have {base}"
    );
    assert!(
        !fs::metadata(&name).unwrap().is_dir(),
        "directory should have been replaced by file"
    );

    rdn = get_all(&q, rdn);
    let stats = q.stats().unwrap();
    assert_eq!(
        (stats.head_q_len, stats.tail_q_len, stats.files.len()),
        (0, 0, 0)
    );
    assert_eq!(rdn, 129 + 129);

    q.clear().unwrap();
    drop(q);

    // A file that was seen at start is missing.
    let tmp2 = tempfile::tempdir().unwrap();
    let q = make_queue(Queue::builder(tmp2.path()).max_mem_items(MAX_MEM_ITEMS));
    put_n(&q, 129, 0);
    let stats = q.stats().unwrap();
    fs::remove_file(q.dir().join(&stats.files[2])).unwrap();

    // Read 48 items, loading from files 0, 1, 2.
    get_n(&q, 48, 0);
    assert_eq!(q.stats().unwrap().files.len(), 3);
    let rdn = get_all(&q, 64);
    let stats = q.stats().unwrap();
    assert_eq!((stats.head_q_len, stats.tail_q_len), (0, 0));
    assert_eq!(rdn, 129);
}

/// Writes 64 items, which leaves 2 overflow files, and corrupts the first
/// with f. Reading must skip the items of the corrupt file.
fn check_corrupt_first_file(q: &Queue, wrn: &mut usize, rdn: &mut usize, f: impl FnOnce(&Path)) {
    *wrn = put_n(q, 64, *wrn);
    let stats = q.stats().unwrap();
    assert_eq!(stats.files.len(), 2, "expected 2 files saved");
    f(&q.dir().join(&stats.files[0]));
    *rdn = get_n(q, 16, *rdn);
    *rdn += 16; // skip the corrupt file
    *rdn = get_n(q, 1, *rdn);
    let stats = q.stats().unwrap();
    assert!(
        stats.files.is_empty(),
        "should not have any overflow files: {:?}",
        stats.files
    );
    *rdn = get_all(q, *rdn);
}

fn truncate(path: &Path, len: u64) {
    OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_len(len)
        .unwrap();
}

#[test]
fn corrupted_files() {
    const MAX_MEM_ITEMS: usize = 32;
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let q = make_queue(Queue::builder(dir).max_mem_items(MAX_MEM_ITEMS));
    let (mut rdn, mut wrn) = (0, 0);

    // Corrupt record length.
    check_corrupt_first_file(&q, &mut wrn, &mut rdn, |p| truncate(p, 2));
    // Corrupt record data.
    check_corrupt_first_file(&q, &mut wrn, &mut rdn, |p| truncate(p, 5));
    // Corrupt record length with an oversize value.
    check_corrupt_first_file(&q, &mut wrn, &mut rdn, |p| {
        let mut f = OpenOptions::new().write(true).open(p).unwrap();
        f.write_all(&((DEFAULT_MAX_ITEM_SIZE * 2) as u32).to_be_bytes())
            .unwrap();
    });
    // Data file replaced by a directory.
    let mut corrupt_dir = None;
    check_corrupt_first_file(&q, &mut wrn, &mut rdn, |p| {
        fs::remove_file(p).unwrap();
        fs::create_dir(p).unwrap();
        corrupt_dir = Some(p.to_path_buf());
    });
    fs::remove_dir(corrupt_dir.unwrap()).unwrap();

    // Corrupt record length and prevent the corrupt file from being renamed.
    put_n(&q, 64, wrn);
    let stats = q.stats().unwrap();
    assert_eq!(stats.files.len(), 2);
    let corrupt = dir.join(&stats.files[0]);
    truncate(&corrupt, 2);
    let rename = cascadeq_path(&corrupt, BAD_FILE_EXT);
    let _ = fs::remove_file(&rename);
    fs::create_dir(&rename).unwrap();
    rdn = get_n(&q, 16, rdn);
    rdn += 16; // skip the corrupt file
    get_n(&q, 1, rdn);
    assert!(q.stats().unwrap().files.is_empty());
    // The bad file was renamed with .bad.1 to avoid the existing .bad.
    let rename1 = cascadeq_path(&rename, ".1");
    assert!(rename1.exists(), "did not find {}", rename1.display());
    fs::remove_file(&rename1).unwrap();
    q.clear().unwrap();
    drop(q);
    fs::remove_dir(&rename).unwrap();

    // Snapshots are removed when all files are consumed.
    let q = make_queue(
        Queue::builder(dir)
            .max_mem_items(MAX_MEM_ITEMS)
            .snapshot_interval(Duration::from_millis(100)),
    );
    // Create overflow files, and corrupt them.
    let wrn = put_n(&q, 70, 0);
    let files = q.stats().unwrap().files;
    for name in &files {
        truncate(&dir.join(name), 0);
    }
    // Wait for an idle snapshot, which writes the head queue to cq-0.dat and
    // then the tail queue to the next file number.
    let tail_snap = dir.join(format!("cq-{:x}.dat", files.len() + 1));
    wait_for("idle snapshot", || tail_snap.exists());
    // Consume the files. When the last one is loaded, file numbering resets,
    // so the tail snapshot is removed and only the head snapshot is left.
    get_n(&q, 16, 0);
    assert!(
        q.stats().unwrap().files.is_empty(),
        "expected all overflow files to be gone"
    );
    assert_eq!(
        dir_names(dir),
        ["cq-0.dat"],
        "expected only the head snapshot left"
    );

    q.clear().unwrap();

    // Renaming bad files is limited to 9 retries.
    put_n(&q, 64, wrn);
    let stats = q.stats().unwrap();
    assert_eq!(stats.files.len(), 2);
    let corrupt = dir.join(&stats.files[0]);
    truncate(&corrupt, 2);
    let rename = cascadeq_path(&corrupt, BAD_FILE_EXT);
    let mut blockers = vec![rename.clone()];
    blockers.extend((1..10).map(|i| cascadeq_path(&rename, &format!(".{i}"))));
    let _ = fs::remove_file(&rename);
    for b in &blockers {
        fs::create_dir(b).unwrap();
    }
    let rdn = get_n(&q, 16, 70);
    get_n(&q, 1, rdn + 16); // skip the corrupt file
    assert!(q.stats().unwrap().files.is_empty());
    assert!(
        !cascadeq_path(&rename, ".10").exists(),
        "should not have bad file \".bad.10\""
    );
    for b in &blockers {
        fs::remove_dir(b).unwrap();
    }
}

fn cascadeq_path(path: &Path, suffix: &str) -> std::path::PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(suffix);
    s.into()
}

#[test]
fn read_all() {
    const MSG_COUNT: usize = 100;
    let tmp = tempfile::tempdir().unwrap();

    let q = make_queue(Queue::builder(tmp.path()).max_mem_items(32));
    put_n(&q, MSG_COUNT, 0);
    assert_eq!(get_all(&q, 0), MSG_COUNT);
    drop(q);

    let q = make_queue(Queue::builder(tmp.path()).max_memory(119));
    put_n(&q, MSG_COUNT, 0);
    assert_eq!(get_all(&q, 0), MSG_COUNT);
}

/// With a byte limit, shifting items from the tail queue to the head queue
/// stops when the head queue reaches the byte limit.
#[test]
fn shift_respects_byte_limit() {
    let tmp = tempfile::tempdir().unwrap();
    // Each item is 6 bytes, and each half-queue holds 60 bytes.
    let q = make_queue(Queue::builder(tmp.path()).max_memory(120));
    put_n(&q, 10, 0); // fills the head queue
    put_n(&q, 10, 10); // fills the tail queue
    get_n(&q, 5, 0); // head queue has room for 5 items
    put_n(&q, 1, 20); // shifts 5 items into the head queue
    let stats = q.stats().unwrap();
    assert_eq!(stats.head_q_bytes, 60, "{stats:?}");
    assert_eq!(stats.head_q_len, 10, "{stats:?}");
    assert_eq!(stats.tail_q_len, 6, "{stats:?}");
    assert_eq!(get_all(&q, 5), 21);
}

#[test]
fn fast_wr_slow_rd_slow_wr_fast_rd() {
    let tmp = tempfile::tempdir().unwrap();
    let q = make_queue(Queue::builder(tmp.path()).max_mem_items(32));
    let (mut rdn, mut wrn) = (0, 0);

    // Write fast, read slow.
    for _ in 0..64 {
        wrn = put_n(&q, 2, wrn);
        rdn = get_n(&q, 1, rdn);
    }
    // Read fast, write slow.
    for _ in 0..63 {
        rdn = get_n(&q, 2, rdn);
        wrn = put_n(&q, 1, wrn);
    }
    get_n(&q, 1, rdn);
    let stats = q.stats().unwrap();
    assert_eq!(
        (stats.head_q_len, stats.tail_q_len, stats.files.len()),
        (0, 0, 0)
    );
}

#[test]
fn stress() {
    const COUNT: usize = 10000;
    let items = rand_items(10, 10, 60, 3);
    let tmp = tempfile::tempdir().unwrap();
    let q = make_queue(
        Queue::builder(tmp.path())
            .snapshot_interval(Duration::from_secs(1))
            .max_memory(8192)
            .max_mem_items(8192),
    );
    let (mut rdn, mut wrn) = (0, 0);
    let mut check = |data: Vec<u8>| {
        assert!(
            data == items[rdn % items.len()],
            "item {rdn} does not match"
        );
        rdn += 1;
    };

    // Write fast, read slow.
    for _ in 0..COUNT {
        for _ in 0..2 {
            q.put(items[wrn % items.len()].clone()).unwrap();
            wrn += 1;
        }
        check(q.out().recv().unwrap());
    }
    // Read fast, write slow.
    for _ in 0..COUNT - 1 {
        check(q.out().recv().unwrap());
        check(q.out().recv().unwrap());
        q.put(items[wrn % items.len()].clone()).unwrap();
        wrn += 1;
    }
    check(q.out().recv().unwrap());

    let stats = q.stats().unwrap();
    assert_eq!(
        (stats.head_q_len, stats.tail_q_len, stats.files.len()),
        (0, 0, 0)
    );
}

#[test]
fn zero_length() {
    let tmp = tempfile::tempdir().unwrap();
    let q = make_queue(Queue::builder(tmp.path()).max_mem_items(32));

    for _ in 0..65 {
        q.put(Vec::new()).unwrap();
    }
    let recv_empty_item = || {
        select! {
            recv(q.out()) -> data => assert!(data.unwrap().is_empty(), "expected zero-length data"),
            recv(q.empty()) -> _ => panic!("should not be empty"),
        }
    };

    recv_empty_item();
    assert_eq!(q.stats().unwrap().files.len(), 3);
    for _ in 0..32 {
        recv_empty_item();
    }
    assert_eq!(q.stats().unwrap().files.len(), 1);
}

#[test]
fn snapshot() {
    const SNAP_INTERVAL: Duration = Duration::from_millis(200);
    const MAX_MEM_ITEMS: usize = 32;
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let builder = Queue::builder(dir)
        .max_mem_items(MAX_MEM_ITEMS)
        .snapshot_interval(SNAP_INTERVAL);

    let q = builder.clone().build().unwrap();
    let mut wrn = put_n(&q, 129, 0);
    thread::sleep(2 * SNAP_INTERVAL);
    let mut rdn = get_n(&q, 128, 0);
    thread::sleep(2 * SNAP_INTERVAL);
    wrn = put_n(&q, 16, wrn);
    q.close().unwrap();
    assert_eq!(dir_names(dir).len(), 2, "expected 2 files");

    let q = builder.clone().build().unwrap();
    rdn = get_all(&q, rdn);
    assert_eq!(rdn, wrn);
    assert_eq!(dir_names(dir), Vec::<String>::new());

    let wrn = put_n(&q, 30, 0);
    thread::sleep(2 * SNAP_INTERVAL);
    let rdn = get_n(&q, 10, 0);
    q.close().unwrap();

    // No items are redelivered after reading in snapshots.
    let q = make_queue(builder.clone());
    assert_eq!(get_all(&q, rdn), wrn);
    assert!(q.stats().unwrap().files.is_empty());

    // Tail snapshot optimization.
    put_n(&q, 48, wrn);
    let stats = q.stats().unwrap();
    assert_eq!(stats.files.len(), 1);
    assert!(
        stats.tail_q_bytes >= stats.max_q_bytes || stats.tail_q_len >= stats.max_q_len,
        "tail queue should be full"
    );
    // Wait for a snapshot. An overflow file is created instead of a tail
    // snapshot. Stats is not activity, so polling it does not delay the
    // snapshot.
    wait_for("idle snapshot", || q.stats().unwrap().files.len() == 2);
    let stats = q.stats().unwrap();
    assert_eq!(stats.files.len(), 2, "{:?}", stats.files);
    assert_eq!(
        (stats.tail_q_bytes, stats.tail_q_len),
        (0, 0),
        "tail queue should be empty"
    );
    assert!(
        stats.head_q_bytes >= stats.max_q_bytes || stats.head_q_len >= stats.max_q_len,
        "head queue should be full"
    );
    q.clear().unwrap();
}

/// Files written by the Go implementation of cascadeq, in the same format,
/// are read by this one.
#[test]
fn reads_go_format_files() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let plain: Vec<u8> = (0..5)
        .flat_map(|i| {
            let item = msg(i);
            let mut rec = (item.len() as u32).to_be_bytes().to_vec();
            rec.extend_from_slice(item.as_bytes());
            rec
        })
        .collect();
    fs::write(dir.join("cq-0.dat"), &plain).unwrap();
    fs::write(dir.join("cq-1.dat.gz"), gzip_file(5, 9)).unwrap();
    let q = make_queue(Queue::builder(dir));
    assert_eq!(get_all(&q, 0), 10);
}
