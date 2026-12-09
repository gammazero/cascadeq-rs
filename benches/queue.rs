//! Throughput and latency benchmarks, matching the Go benchmarks of
//! cascadeq so that the two can be compared.
//!
//! Run with `cargo bench`, or `cargo bench -- <filter>` to run only the
//! benchmarks whose names contain filter.

use std::thread;
use std::time::{Duration, Instant};

use cascadeq::Queue;

/// Returns an item of the given size. Compressible items look like text so
/// that gzip has real work to do.
fn make_item(size: usize, compressible: bool) -> Vec<u8> {
    let mut state = size as u64 | 1;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    if compressible {
        const WORDS: &[u8] =
            b"lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor ";
        return (0..size)
            .map(|i| WORDS[(i + (next() % 4) as usize) % WORDS.len()])
            .collect();
    }
    (0..size).map(|_| next() as u8).collect()
}

struct Report {
    name: String,
    ops: usize,
    bytes_per_op: usize,
    elapsed: Duration,
    latencies: Vec<Duration>,
}

impl Report {
    fn print(mut self) {
        let ns_per_op = self.elapsed.as_nanos() as f64 / self.ops as f64;
        let mb_per_s = (self.bytes_per_op * self.ops) as f64 / self.elapsed.as_secs_f64() / 1e6;
        let mut line = format!(
            "{:<36} {:>10} ops {:>10.1} ns/op {:>9.1} MB/s",
            self.name, self.ops, ns_per_op, mb_per_s
        );
        if !self.latencies.is_empty() {
            self.latencies.sort_unstable();
            let pct = |p: f64| {
                let i = ((self.latencies.len() - 1) as f64 * p) as usize;
                self.latencies[i].as_nanos() as f64 / 1e3
            };
            line += &format!(
                "  p50 {:.1}µs  p99 {:.1}µs  p99.9 {:.1}µs  max {:.1}µs",
                pct(0.5),
                pct(0.99),
                pct(0.999),
                pct(1.0)
            );
        }
        println!("{line}");
    }
}

fn new_queue(gzip: bool) -> (tempfile::TempDir, Queue) {
    let tmp = tempfile::tempdir().unwrap();
    let q = Queue::builder(tmp.path()).gzip(gzip).build().unwrap();
    (tmp, q)
}

fn suffix(gzip: bool) -> &'static str {
    if gzip { "/gzip" } else { "" }
}

/// A sustained producer with no consumer, so the queue is continually
/// overflowing to disk. Uses default memory limits (1 MiB, 4096 items).
fn put_only(filter: &str) {
    for gzip in [false, true] {
        for (size, ops) in [(64, 1_000_000), (1024, 300_000), (16384, 30_000)] {
            let name = format!("put_only/size={size}{}", suffix(gzip));
            if !name.contains(filter) {
                continue;
            }
            let item = make_item(size, gzip);
            let (_tmp, q) = new_queue(gzip);
            let mut latencies = Vec::with_capacity(ops);
            let start = Instant::now();
            for _ in 0..ops {
                let t = Instant::now();
                q.put(item.clone()).unwrap();
                latencies.push(t.elapsed());
            }
            let elapsed = start.elapsed();
            q.clear().unwrap();
            q.close().unwrap();
            Report {
                name,
                ops,
                bytes_per_op: size,
                elapsed,
                latencies,
            }
            .print();
        }
    }
}

/// A producer and a slower concurrent consumer that reads one item for
/// every four written. The queue grows, so overflow files are written while
/// the consumer reads files back.
fn producer_consumer(filter: &str) {
    for gzip in [false, true] {
        for (size, ops) in [(256, 600_000), (4096, 200_000)] {
            let name = format!("producer_consumer/size={size}{}", suffix(gzip));
            if !name.contains(filter) {
                continue;
            }
            let item = make_item(size, gzip);
            let (_tmp, q) = new_queue(gzip);
            let mut latencies = Vec::with_capacity(ops);
            let start = Instant::now();
            thread::scope(|s| {
                s.spawn(|| {
                    for _ in 0..ops / 4 {
                        q.out().recv().unwrap();
                    }
                });
                for _ in 0..ops {
                    let t = Instant::now();
                    q.put(item.clone()).unwrap();
                    latencies.push(t.elapsed());
                }
            });
            let elapsed = start.elapsed();
            q.clear().unwrap();
            q.close().unwrap();
            Report {
                name,
                ops,
                bytes_per_op: size,
                elapsed,
                latencies,
            }
            .print();
        }
    }
}

/// Writes batches of 100 items with no consumer.
fn put_batch(filter: &str) {
    for gzip in [false, true] {
        let name = format!("put_batch/size=1024{}", suffix(gzip));
        if !name.contains(filter) {
            continue;
        }
        const OPS: usize = 3000;
        let item = make_item(1024, gzip);
        let (_tmp, q) = new_queue(gzip);
        let mut latencies = Vec::with_capacity(OPS);
        let start = Instant::now();
        for _ in 0..OPS {
            let batch = vec![item.clone(); 100];
            let t = Instant::now();
            q.put_batch(batch).unwrap();
            latencies.push(t.elapsed());
        }
        let elapsed = start.elapsed();
        q.clear().unwrap();
        q.close().unwrap();
        Report {
            name,
            ops: OPS,
            bytes_per_op: 1024 * 100,
            elapsed,
            latencies,
        }
        .print();
    }
}

/// Fills a queue with 2048 items with an item limit of 256, then empties it.
fn fill_empty(filter: &str) {
    let name = "fill_empty/2048".to_string();
    if !name.contains(filter) {
        return;
    }
    const ROUNDS: usize = 200;
    let msgs: Vec<Vec<u8>> = (0..2048).map(|i| i.to_string().into_bytes()).collect();
    let tmp = tempfile::tempdir().unwrap();
    let q = Queue::builder(tmp.path())
        .max_mem_items(256)
        .build()
        .unwrap();
    let start = Instant::now();
    for _ in 0..ROUNDS {
        for m in &msgs {
            q.put(m.clone()).unwrap();
        }
        for m in &msgs {
            assert_eq!(q.out().recv().unwrap().len(), m.len());
        }
    }
    let elapsed = start.elapsed();
    q.close().unwrap();
    Report {
        name,
        ops: ROUNDS,
        bytes_per_op: 0,
        elapsed,
        latencies: Vec::new(),
    }
    .print();
}

/// Puts and then reads in-memory items one at a time, to measure the cost
/// of a round trip to the event loop.
fn put_get(filter: &str) {
    for size in [16, 1024] {
        let name = format!("put_get/size={size}");
        if !name.contains(filter) {
            continue;
        }
        const OPS: usize = 500_000;
        let item = vec![0u8; size];
        let tmp = tempfile::tempdir().unwrap();
        let q = Queue::new(tmp.path()).unwrap();
        let (mut put_time, mut recv_time) = (Duration::ZERO, Duration::ZERO);
        let start = Instant::now();
        for _ in 0..OPS {
            let t = Instant::now();
            q.put(item.clone()).unwrap();
            let t2 = Instant::now();
            q.out().recv().unwrap();
            put_time += t2 - t;
            recv_time += t2.elapsed();
        }
        let elapsed = start.elapsed();
        println!(
            "  put {:.0} ns, recv {:.0} ns",
            put_time.as_nanos() as f64 / OPS as f64,
            recv_time.as_nanos() as f64 / OPS as f64
        );
        q.close().unwrap();
        Report {
            name,
            ops: OPS,
            bytes_per_op: size,
            elapsed,
            latencies: Vec::new(),
        }
        .print();
    }
}

/// Drains items in batches of different sizes.
fn drain(filter: &str) {
    for batch in [1, 16, 256] {
        let name = format!("drain/batch={batch}");
        if !name.contains(filter) {
            continue;
        }
        const ITEMS: usize = 256 * 1000;
        let tmp = tempfile::tempdir().unwrap();
        let q = Queue::builder(tmp.path())
            .max_mem_items(64)
            .max_item_size(256)
            .max_memory(4 * cascadeq::DEFAULT_MAX_MEMORY)
            .build()
            .unwrap();
        let item = vec![0u8; 256];
        for _ in 0..ITEMS {
            q.put(item.clone()).unwrap();
        }
        let mut dst = Vec::with_capacity(batch);
        let ops = ITEMS / batch;
        let start = Instant::now();
        for _ in 0..ops {
            dst.clear();
            q.drain(&mut dst, batch).unwrap();
        }
        let elapsed = start.elapsed();
        q.close().unwrap();
        Report {
            name,
            ops,
            bytes_per_op: 256 * batch,
            elapsed,
            latencies: Vec::new(),
        }
        .print();
    }
}

fn main() {
    // Cargo passes "--bench"; any other argument is a name filter.
    let filter = std::env::args()
        .skip(1)
        .find(|a| !a.starts_with("--"))
        .unwrap_or_default();
    put_only(&filter);
    producer_consumer(&filter);
    put_batch(&filter);
    fill_empty(&filter);
    put_get(&filter);
    drain(&filter);
}
