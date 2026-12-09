#![allow(dead_code)]

use std::fs;
use std::io::{self, Write};
use std::ops::Deref;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use cascadeq::crossbeam_channel::{after, select};
use cascadeq::{Builder, Queue};
use tracing::Dispatch;
use tracing_subscriber::fmt::MakeWriter;

/// A queue that is closed when dropped, failing the test if closing fails.
pub struct TestQueue(pub Option<Queue>);

impl Deref for TestQueue {
    type Target = Queue;
    fn deref(&self) -> &Queue {
        self.0.as_ref().expect("queue")
    }
}

impl Drop for TestQueue {
    fn drop(&mut self) {
        if let Some(q) = self.0.take() {
            let res = q.close();
            if !thread::panicking() {
                res.expect("close queue");
            }
        }
    }
}

pub fn make_queue(b: Builder) -> TestQueue {
    TestQueue(Some(b.build().expect("create queue")))
}

/// Returns the message of err followed by those of its chain of causes.
pub fn chain(err: &(dyn std::error::Error + 'static)) -> String {
    let mut msg = err.to_string();
    let mut source = err.source();
    while let Some(err) = source {
        msg.push_str(": ");
        msg.push_str(&err.to_string());
        source = err.source();
    }
    msg
}

/// Formats item n as the tests write it.
pub fn msg(n: usize) -> String {
    format!("{n:06}")
}

/// Puts n items numbered from wrn, and returns the next number.
pub fn put_n(q: &Queue, n: usize, mut wrn: usize) -> usize {
    for _ in 0..n {
        q.put(msg(wrn)).expect("put");
        wrn += 1;
    }
    wrn
}

/// Reads n items, checking that they are numbered from rdn, and returns the
/// next number.
#[track_caller]
pub fn get_n(q: &Queue, n: usize, mut rdn: usize) -> usize {
    for _ in 0..n {
        let data = q
            .out()
            .recv_timeout(Duration::from_secs(10))
            .expect("receive item");
        assert_eq!(String::from_utf8_lossy(&data), msg(rdn));
        rdn += 1;
    }
    rdn
}

/// Reads items until the queue is empty, checking that they are numbered
/// from rdn, and returns the next number.
#[track_caller]
pub fn get_all(q: &Queue, mut rdn: usize) -> usize {
    loop {
        select! {
            recv(q.out()) -> data => {
                let data = data.expect("receive item");
                assert_eq!(String::from_utf8_lossy(&data), msg(rdn));
                rdn += 1;
            }
            recv(q.empty()) -> _ => return rdn,
            recv(after(Duration::from_secs(10))) -> _ => panic!("timed out reading items"),
        }
    }
}

/// Returns the sorted names of the entries in dir.
pub fn dir_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .expect("read dir")
        .map(|e| {
            e.expect("dir entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort();
    names
}

/// Makes a directory at path that holds a file, so that removing or
/// replacing path fails.
pub fn make_blocking_dir(path: &Path) {
    fs::create_dir(path).expect("create blocking dir");
    fs::write(path.join("somefile"), b"").expect("create file in blocking dir");
}

/// Collects log output for checking in tests.
#[derive(Clone, Default)]
pub struct LogBuf(Arc<Mutex<Vec<u8>>>);

impl LogBuf {
    pub fn contents(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }

    pub fn dispatch(&self, level: tracing::Level) -> Dispatch {
        Dispatch::new(
            tracing_subscriber::fmt()
                .with_writer(self.clone())
                .with_max_level(level)
                .finish(),
        )
    }
}

impl Write for LogBuf {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for LogBuf {
    type Writer = LogBuf;
    fn make_writer(&'a self) -> LogBuf {
        self.clone()
    }
}

/// A small deterministic random number generator (SplitMix64), so that tests
/// need no extra dependency.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Returns a number in 0..n.
    pub fn below(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }

    pub fn fill(&mut self, buf: &mut [u8]) {
        for chunk in buf.chunks_mut(8) {
            let r = self.next_u64().to_le_bytes();
            chunk.copy_from_slice(&r[..chunk.len()]);
        }
    }
}

/// Returns n random alphanumeric items with lengths from min_len to max_len.
pub fn rand_items(n: usize, min_len: usize, max_len: usize, seed: u64) -> Vec<Vec<u8>> {
    const CHARSET: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let mut rng = Rng::new(seed);
    (0..n)
        .map(|_| {
            let len = min_len + rng.below(max_len + 1 - min_len);
            (0..len)
                .map(|_| CHARSET[rng.below(CHARSET.len())])
                .collect()
        })
        .collect()
}

/// Returns count incompressible items of the given size, each starting with
/// its number.
pub fn large_items(count: usize, size: usize, seed: u64) -> Vec<Vec<u8>> {
    let mut rng = Rng::new(seed);
    (0..count)
        .map(|i| {
            let mut item = vec![0; size];
            rng.fill(&mut item);
            item[..6].copy_from_slice(msg(i).as_bytes());
            item
        })
        .collect()
}

/// Waits until cond is true, failing the test if it is not true within 10
/// seconds. Use it instead of sleeping for a time that an event, such as an
/// idle snapshot, usually takes: under load or a background scheduling
/// policy, timers fire late.
#[track_caller]
pub fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !cond() {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        thread::sleep(Duration::from_millis(5));
    }
}
