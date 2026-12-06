/*
 * ringfire — Lock-free shared-memory IPC ring buffer for Linux
 * Copyright (c) 2026 Alexander Panasenko
 *
 * Contact: alex@prod.codes
 * Author: https://prod.codes/about/
 * Project: https://github.com/alex09x/ringfire
 * SPDX-License-Identifier: MIT OR Apache-2.0
 */

//! Publish-to-wake latency of sleeping consumers, each in its own process.
//!
//! For every mode (`async`: `AsyncRingConsumer` on an io_uring futex wait; `blocking`:
//! `RingConsumer::recv_timeout`) and consumer count, the ring idles until every consumer
//! sleeps in the kernel, then one record stamped with `CLOCK_MONOTONIC` is published.
//! Each consumer records the time from that stamp until it holds the record.
//!
//! ```text
//! cargo run --release --example wake_latency -- [--samples 500] [--consumers 1,8,32] [--modes async,blocking]
//! ```

use memmap2::MmapMut;
use ringfire::{AsyncRingConsumer, RecvStatus, RingConsumer, RingProducer, WaitTarget};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
#[repr(C)]
struct Stamp {
    seq: u64,
    published_ns: u64,
}

fn now_ns() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
}

/// Counters shared by all processes: per consumer the last sequence read, then the
/// latency of every (consumer, sample).
struct Shared(MmapMut);
impl Shared {
    fn open(path: &Path, len: Option<usize>) -> Self {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(len.is_some())
            .open(path)
            .unwrap();
        if let Some(len) = len {
            file.set_len(len as u64 * 8).unwrap();
        }
        Self(unsafe { MmapMut::map_mut(&file).unwrap() })
    }
    fn at(&self, i: usize) -> &AtomicU64 {
        assert!(i < self.0.len() / 8);
        unsafe { &*self.0.as_ptr().cast::<AtomicU64>().add(i) }
    }
}

struct Children(Vec<Child>);
impl Drop for Children {
    fn drop(&mut self) {
        for child in &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn consumer(dir: &Path, mode: &str, id: usize, consumers: usize, samples: usize) {
    let shared = Shared::open(&dir.join("shared"), None);
    let ring = dir.join("ring");
    let record = |seq: u64, stamp: Stamp| {
        assert_eq!(stamp.seq, seq);
        shared
            .at(consumers + id * samples + seq as usize - 1)
            .store(now_ns() - stamp.published_ns, Ordering::SeqCst);
        shared.at(id).store(seq, Ordering::SeqCst);
    };
    if mode == "async" {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut c = AsyncRingConsumer::<Stamp>::attach(&ring)
                .unwrap()
                .with_spins(0);
            for seq in 1..=samples as u64 {
                let stamp = c.recv().await.unwrap();
                record(seq, stamp);
            }
        });
    } else {
        let mut c = RingConsumer::<Stamp>::attach(&ring).unwrap();
        for seq in 1..=samples as u64 {
            match c.recv_timeout(Duration::from_secs(60)) {
                RecvStatus::Ok(stamp) => record(seq, stamp),
                other => panic!(
                    "sample {seq}: {}",
                    if matches!(other, RecvStatus::Empty) {
                        "no wake-up"
                    } else {
                        "lapped"
                    }
                ),
            }
        }
    }
}

fn percentile(sorted: &[u64], p: f64) -> f64 {
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx] as f64 / 1000.0
}

fn measure(mode: &str, consumers: usize, samples: usize) {
    let dir = PathBuf::from(format!(
        "/dev/shm/ringfire-wake-latency-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir(&dir).unwrap();
    let ring = dir.join("ring");
    let mut producer = RingProducer::<Stamp>::create(&ring, 4096).unwrap();
    let observer = RingConsumer::<Stamp>::attach(&ring).unwrap();
    let shared = Shared::open(&dir.join("shared"), Some(consumers + consumers * samples));
    let mut kids = Children(Vec::new());
    for id in 0..consumers {
        kids.0.push(
            Command::new(std::env::current_exe().unwrap())
                .env(
                    "RF_LATENCY_CHILD",
                    format!("{}|{mode}|{id}|{consumers}|{samples}", dir.display()),
                )
                .spawn()
                .unwrap(),
        );
    }
    // The coordinator sleeps between checks: spinning would take a CPU from a consumer.
    let wait = |what: &str, done: &dyn Fn() -> bool| {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !done() {
            assert!(Instant::now() < deadline, "{what}");
            std::thread::sleep(Duration::from_micros(50));
        }
    };
    let sleepers = || {
        observer
            .ring_header()
            .waiting_consumers
            .load(Ordering::SeqCst) as usize
    };
    for seq in 1..=samples as u64 {
        wait("consumers did not go to sleep", &|| sleepers() == consumers);
        std::thread::sleep(Duration::from_millis(2));
        producer.push(&Stamp {
            seq,
            published_ns: now_ns(),
        });
        wait("a consumer did not wake", &|| {
            (0..consumers).all(|i| shared.at(i).load(Ordering::SeqCst) == seq)
        });
    }
    for child in &mut kids.0 {
        assert!(child.wait().unwrap().success());
    }
    let lat = |i: usize| shared.at(consumers + i).load(Ordering::SeqCst);
    let mut all: Vec<u64> = (0..consumers * samples).map(lat).collect();
    let mut last: Vec<u64> = (0..samples)
        .map(|s| (0..consumers).map(|c| lat(c * samples + s)).max().unwrap())
        .collect();
    all.sort_unstable();
    last.sort_unstable();
    println!(
        "| {mode:<8} | {consumers:>3} | {:>8.1} | {:>8.1} | {:>8.1} | {:>14.1} | {:>14.1} |",
        percentile(&all, 0.5),
        percentile(&all, 0.99),
        *all.last().unwrap() as f64 / 1000.0,
        percentile(&last, 0.5),
        percentile(&last, 0.99),
    );
    drop(kids);
    let _ = std::fs::remove_dir_all(&dir);
}

fn main() {
    if let Ok(spec) = std::env::var("RF_LATENCY_CHILD") {
        let parts: Vec<&str> = spec.split('|').collect();
        let num = |i: usize| parts[i].parse::<usize>().unwrap();
        return consumer(Path::new(parts[0]), parts[1], num(2), num(3), num(4));
    }
    let args: Vec<String> = std::env::args().collect();
    let arg = |name: &str, default: &str| {
        args.iter()
            .position(|a| a == name)
            .map_or(default.to_string(), |i| args[i + 1].clone())
    };
    let samples: usize = arg("--samples", "500").parse().unwrap();
    let counts: Vec<usize> = arg("--consumers", "1,8,32")
        .split(',')
        .map(|c| c.parse().unwrap())
        .collect();
    let modes = arg("--modes", "async,blocking");
    println!(
        "{samples} samples per row; each sample: idle ring, every consumer asleep, one publish (us)"
    );
    println!(
        "| mode     |   N |      p50 |      p99 |      max | last-woken p50 | last-woken p99 |"
    );
    println!(
        "|----------|----:|---------:|---------:|---------:|---------------:|---------------:|"
    );
    for mode in modes.split(',') {
        for &n in &counts {
            measure(mode, n, samples);
        }
    }
}
