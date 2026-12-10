/*
 * ringfire — Lock-free shared-memory IPC ring buffer for Linux
 * Copyright (c) 2026 Alexander Panasenko
 *
 * Contact: alex@prod.codes
 * Author: https://prod.codes/about/
 * Project: https://github.com/alex09x/ringfire
 * SPDX-License-Identifier: MIT OR Apache-2.0
 */

//! Wake-up notifications across processes: every sleeping consumer wakes on every publish,
//! no wake-up is lost under stress, dropped waits leak nothing, one wait covers two rings,
//! idle consumers use no CPU, and blocked kernel features are reported.
//!
//! Multi-process tests re-run this test binary as child processes, selected with
//! `--exact <test>` and configured through `RF_*` environment variables.
#![cfg(all(feature = "tokio", target_os = "linux"))]

use memmap2::MmapMut;
use ringfire::notify::check_support;
use ringfire::{
    AsyncRingConsumer, FutexNotifier, RecvStatus, RingConsumer, RingProducer, RingfireError,
    WaitTarget,
};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
struct Record {
    seq: u64,
    /// `CLOCK_MONOTONIC` nanoseconds at publish.
    stamp: u64,
    check: [u64; 6],
}

impl Record {
    fn new(seq: u64) -> Self {
        Self {
            seq,
            stamp: now_ns(),
            check: [seq * 3, seq * 5, seq * 7, seq * 11, seq * 13, !seq],
        }
    }
    fn assert_valid(&self, seq: u64) {
        assert_eq!(self.seq, seq, "records out of order");
        assert_eq!(self.check, Record::new(seq).check, "torn record {seq}");
    }
}

fn now_ns() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
}

/// A receive that took this long was not woken by the publish.
const NO_WAKE: Duration = Duration::from_secs(5);
/// Consumers' own timeouts: far beyond `NO_WAKE`, so a lost wake-up shows as a stall.
const CONSUMER_TIMEOUT: Duration = Duration::from_secs(60);

struct Dir(PathBuf);
impl Dir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let base = if Path::new("/dev/shm").is_dir() {
            PathBuf::from("/dev/shm")
        } else {
            std::env::temp_dir()
        };
        let path = base.join(format!(
            "ringfire-notify-{tag}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Array of `u64` counters in a file, mapped by every process of a test.
struct Shared {
    map: MmapMut,
}
impl Shared {
    fn create(path: &Path, len: usize) -> Self {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)
            .unwrap();
        file.set_len(len as u64 * 8).unwrap();
        Self {
            map: unsafe { MmapMut::map_mut(&file).unwrap() },
        }
    }
    fn open(path: &Path) -> Self {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        Self {
            map: unsafe { MmapMut::map_mut(&file).unwrap() },
        }
    }
    fn at(&self, i: usize) -> &AtomicU64 {
        assert!(i < self.map.len() / 8);
        unsafe { &*self.map.as_ptr().cast::<AtomicU64>().add(i) }
    }
}

fn env<T: std::str::FromStr>(name: &str) -> Option<T> {
    std::env::var(name).ok().map(|v| v.parse().ok().unwrap())
}

/// Child processes of one test; killed and reaped if the test fails.
#[derive(Default)]
struct Children(Vec<Child>);
impl Children {
    fn spawn(&mut self, test: &str, vars: &[(&str, String)]) {
        let mut cmd = Command::new(std::env::current_exe().unwrap());
        cmd.args(["--exact", test, "--nocapture", "--test-threads=1"]);
        for (k, v) in vars {
            cmd.env(k, v);
        }
        self.0.push(cmd.spawn().unwrap());
    }
    /// Fails the test if a child already exited unsuccessfully.
    fn check(&mut self) {
        for (i, child) in self.0.iter_mut().enumerate() {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(status.success(), "child {i} failed: {status}");
            }
        }
    }
    fn wait_success(&mut self, limit: Duration) {
        let deadline = Instant::now() + limit;
        for (i, child) in self.0.iter_mut().enumerate() {
            loop {
                if let Some(status) = child.try_wait().unwrap() {
                    assert!(status.success(), "child {i} failed: {status}");
                    break;
                }
                assert!(Instant::now() < deadline, "child {i} did not finish");
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }
}
impl Drop for Children {
    fn drop(&mut self) {
        for child in &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Polls `done` until it holds; fails with `what()` after `limit` or if a child failed.
fn wait_until(
    limit: Duration,
    kids: &mut Children,
    mut done: impl FnMut() -> bool,
    what: impl Fn() -> String,
) {
    let deadline = Instant::now() + limit;
    let mut spins = 0u32;
    while !done() {
        if Instant::now() >= deadline {
            panic!("{}", what());
        }
        spins += 1;
        if spins.is_multiple_of(1024) {
            kids.check();
            std::thread::yield_now();
        }
        std::hint::spin_loop();
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn sleepers(target: &impl WaitTarget) -> u32 {
    target
        .ring_header()
        .waiting_consumers
        .load(Ordering::SeqCst)
}

/// Receives record `seq` from an async or blocking consumer, asserting it arrived intact.
enum Reader {
    Async(Box<(tokio::runtime::Runtime, AsyncRingConsumer<Record>)>),
    Blocking(RingConsumer<Record>),
}
impl Reader {
    fn attach(mode: &str, ring: &Path) -> Self {
        match mode {
            "async" => {
                let rt = runtime();
                let c = AsyncRingConsumer::attach(ring).unwrap().with_spins(0);
                Self::Async(Box::new((rt, c)))
            }
            "blocking" => Self::Blocking(RingConsumer::attach(ring).unwrap()),
            other => panic!("unknown mode {other}"),
        }
    }
    fn recv(&mut self, seq: u64) -> Record {
        let record = match self {
            Self::Async(reader) => {
                let (rt, c) = &mut **reader;
                let (record, lost) = rt
                    .block_on(async {
                        tokio::time::timeout(CONSUMER_TIMEOUT, c.recv_detailed()).await
                    })
                    .unwrap_or_else(|_| panic!("record {seq}: no wake-up"))
                    .unwrap();
                assert_eq!(lost, 0);
                record
            }
            Self::Blocking(c) => match c.recv_timeout(CONSUMER_TIMEOUT) {
                RecvStatus::Ok(record) => record,
                RecvStatus::Empty => panic!("record {seq}: no wake-up"),
                RecvStatus::Lapped { skipped, .. } => panic!("record {seq}: {skipped} lost"),
            },
        };
        record.assert_valid(seq);
        record
    }
}

// ---------------------------------------------------------------------------------------
// Dozens of consumers sleeping on one ring: every publish wakes every one of them.

const MANY: usize = 32;
const MANY_ROUNDS: u64 = 200;

fn many_consumers(test: &str, mode: &str) {
    if let Some(dir) = env::<PathBuf>("RF_DIR") {
        let id: usize = env("RF_ID").unwrap();
        let acks = Shared::open(&dir.join("acks"));
        let mut reader = Reader::attach(mode, &dir.join("ring"));
        acks.at(MANY).fetch_add(1, Ordering::SeqCst);
        let mut worst = 0;
        for seq in 1..=MANY_ROUNDS {
            let record = reader.recv(seq);
            worst = worst.max(now_ns() - record.stamp);
            acks.at(id).store(seq, Ordering::SeqCst);
        }
        assert!(
            Duration::from_nanos(worst) < NO_WAKE,
            "consumer {id} woke {worst} ns after a publish"
        );
        return;
    }

    let dir = Dir::new(mode);
    let ring = dir.0.join("ring");
    let mut producer = RingProducer::<Record>::create(&ring, 1024).unwrap();
    let observer = RingConsumer::<Record>::attach(&ring).unwrap();
    let acks = Shared::create(&dir.0.join("acks"), MANY + 1);
    let mut kids = Children::default();
    for id in 0..MANY {
        kids.spawn(
            test,
            &[
                ("RF_DIR", dir.0.display().to_string()),
                ("RF_ID", id.to_string()),
            ],
        );
    }
    wait_until(
        Duration::from_secs(60),
        &mut kids,
        || acks.at(MANY).load(Ordering::SeqCst) == MANY as u64,
        || "consumers did not attach".into(),
    );
    let start = Instant::now();
    for seq in 1..=MANY_ROUNDS {
        // All of them asleep in the kernel before each publish.
        wait_until(
            NO_WAKE,
            &mut kids,
            || sleepers(&observer) == MANY as u32,
            || {
                format!(
                    "only {} of {MANY} consumers went to sleep before record {seq}",
                    sleepers(&observer)
                )
            },
        );
        std::thread::sleep(Duration::from_millis(1));
        producer.push(&Record::new(seq));
        wait_until(
            NO_WAKE,
            &mut kids,
            || (0..MANY).all(|i| acks.at(i).load(Ordering::SeqCst) == seq),
            || {
                let late: Vec<usize> = (0..MANY)
                    .filter(|&i| acks.at(i).load(Ordering::SeqCst) < seq)
                    .collect();
                format!("consumers {late:?} did not wake for record {seq}")
            },
        );
    }
    kids.wait_success(Duration::from_secs(30));
    assert_eq!(sleepers(&observer), 0);
    eprintln!(
        "{MANY} {mode} consumers: {MANY_ROUNDS} publishes, each woke all of them, in {:?}",
        start.elapsed()
    );
}

#[test]
fn thirty_two_async_consumers_all_wake_on_every_publish() {
    many_consumers(
        "thirty_two_async_consumers_all_wake_on_every_publish",
        "async",
    );
}

#[test]
fn thirty_two_blocking_consumers_all_wake_on_every_publish() {
    many_consumers(
        "thirty_two_blocking_consumers_all_wake_on_every_publish",
        "blocking",
    );
}

// ---------------------------------------------------------------------------------------
// Lost-wake-up stress: bursts with random idle gaps, consumers constantly falling asleep
// and waking. The producer waits for every consumer to read each burst; a lost wake-up
// leaves a consumer asleep with the burst unread, which the producer reports as a stall.

const STRESS_CONSUMERS: usize = 8;
/// Shared counters: acks per consumer, then attached, publishes that found sleepers,
/// publishes that found every consumer asleep, worst ack latency (ns), records published,
/// ring created.
const ATTACHED: usize = STRESS_CONSUMERS;
const SLEEPING_PUBLISHES: usize = STRESS_CONSUMERS + 1;
const ALL_ASLEEP_PUBLISHES: usize = STRESS_CONSUMERS + 2;
const WORST_ACK: usize = STRESS_CONSUMERS + 3;
const RECORDS: usize = STRESS_CONSUMERS + 4;
const RING_READY: usize = STRESS_CONSUMERS + 5;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// Burst sizes are drawn from a fixed seed, so consumers know the total in advance.
fn stress_total(iterations: u64) -> u64 {
    let mut sizes = Rng(0x9E37_79B9_7F4A_7C15);
    (0..iterations).map(|_| 1 + sizes.next() % 4).sum()
}

fn lost_wakeup_stress(test: &str, producer_barrier: &str) {
    let iterations: u64 = env("RINGFIRE_WAKE_STRESS_ITERS").unwrap_or(20_000);
    if let Some(dir) = env::<PathBuf>("RF_DIR") {
        let shared = Shared::open(&dir.join("shared"));
        let ring = dir.join("ring");
        if env::<String>("RF_ROLE").as_deref() == Some("producer") {
            return stress_producer(&shared, &ring, iterations, producer_barrier);
        }
        let id: usize = env("RF_ID").unwrap();
        let mode = if id.is_multiple_of(2) {
            "async"
        } else {
            "blocking"
        };
        let mut reader = Reader::attach(mode, &ring);
        shared.at(ATTACHED).fetch_add(1, Ordering::SeqCst);
        for seq in 1..=stress_total(iterations) {
            reader.recv(seq);
            shared.at(id).store(seq, Ordering::SeqCst);
        }
        return;
    }

    let dir = Dir::new("stress");
    let shared = Shared::create(&dir.0.join("shared"), RING_READY + 1);
    let mut kids = Children::default();
    let vars = |role: &str, id: usize| {
        vec![
            ("RF_DIR", dir.0.display().to_string()),
            ("RF_ROLE", role.to_string()),
            ("RF_ID", id.to_string()),
        ]
    };
    kids.spawn(test, &vars("producer", 0));
    wait_until(
        Duration::from_secs(60),
        &mut kids,
        || shared.at(RING_READY).load(Ordering::SeqCst) == 1,
        || "producer did not create the ring".into(),
    );
    for id in 0..STRESS_CONSUMERS {
        kids.spawn(test, &vars("consumer", id));
    }
    let start = Instant::now();
    kids.wait_success(Duration::from_secs(3600));
    let records = shared.at(RECORDS).load(Ordering::SeqCst);
    eprintln!(
        "{producer_barrier} producer: {iterations} bursts, {records} records to {STRESS_CONSUMERS} consumers in {:?}; \
         {} publishes found sleepers, {} found every consumer asleep, {} raced a consumer still on its way \
         to sleep; slowest burst fully read after {} us; no wake-up lost",
        start.elapsed(),
        shared.at(SLEEPING_PUBLISHES).load(Ordering::SeqCst),
        shared.at(ALL_ASLEEP_PUBLISHES).load(Ordering::SeqCst),
        iterations - shared.at(ALL_ASLEEP_PUBLISHES).load(Ordering::SeqCst),
        shared.at(WORST_ACK).load(Ordering::SeqCst) / 1000,
    );
    assert_eq!(records, stress_total(iterations));
    assert!(
        shared.at(SLEEPING_PUBLISHES).load(Ordering::SeqCst) > iterations / 100,
        "consumers rarely slept"
    );
}

fn stress_producer(shared: &Shared, ring: &Path, iterations: u64, barrier: &str) {
    if barrier == "fence" {
        // Without membarrier the producer publishes behind a full fence instead.
        block_syscall(libc::SYS_membarrier);
    }
    let mut producer = RingProducer::<Record>::create(ring, 1 << 16).unwrap();
    let observer = RingConsumer::<Record>::attach(ring).unwrap();
    shared.at(RING_READY).store(1, Ordering::SeqCst);
    let all = STRESS_CONSUMERS as u32;
    let deadline = Instant::now() + Duration::from_secs(60);
    while shared.at(ATTACHED).load(Ordering::SeqCst) < STRESS_CONSUMERS as u64 {
        assert!(Instant::now() < deadline, "consumers did not attach");
        std::thread::sleep(Duration::from_millis(1));
    }
    let (mut sizes, mut gaps) = (Rng(0x9E37_79B9_7F4A_7C15), Rng(0xD1B5_4A32_D192_ED03));
    let (mut seq, mut sleeping, mut all_asleep, mut worst) = (0u64, 0u64, 0u64, 0u64);
    for iteration in 0..iterations {
        // Idle gap: consumers are caught spinning, registering, re-checking or asleep. Most
        // gaps are short, so publishes keep landing while consumers fall asleep.
        let gap = Duration::from_nanos(match gaps.next() % 4 {
            0 => 0,
            1 => gaps.next() % 3_000,
            2 => gaps.next() % 15_000,
            _ => gaps.next() % 40_000,
        });
        let idle = Instant::now();
        while idle.elapsed() < gap {
            std::hint::spin_loop();
        }
        let found = sleepers(&observer);
        sleeping += u64::from(found > 0);
        all_asleep += u64::from(found == all);
        let burst = 1 + sizes.next() % 4;
        let published = Instant::now();
        for _ in 0..burst {
            seq += 1;
            producer.push(&Record::new(seq));
        }
        while (0..STRESS_CONSUMERS).any(|i| shared.at(i).load(Ordering::SeqCst) < seq) {
            if published.elapsed() > NO_WAKE {
                let late: Vec<(usize, u64)> = (0..STRESS_CONSUMERS)
                    .map(|i| (i, shared.at(i).load(Ordering::SeqCst)))
                    .filter(|&(_, ack)| ack < seq)
                    .collect();
                panic!(
                    "lost wake-up at burst {iteration} (records up to {seq}): consumers (id, last read) {late:?} \
                     stalled, {} counted asleep",
                    sleepers(&observer)
                );
            }
            std::hint::spin_loop();
        }
        worst = worst.max(published.elapsed().as_nanos() as u64);
    }
    shared
        .at(SLEEPING_PUBLISHES)
        .store(sleeping, Ordering::SeqCst);
    shared
        .at(ALL_ASLEEP_PUBLISHES)
        .store(all_asleep, Ordering::SeqCst);
    shared.at(WORST_ACK).store(worst, Ordering::SeqCst);
    shared.at(RECORDS).store(seq, Ordering::SeqCst);
}

#[test]
fn no_wakeup_lost_under_bursts_with_membarrier_producer() {
    lost_wakeup_stress(
        "no_wakeup_lost_under_bursts_with_membarrier_producer",
        "membarrier",
    );
}

#[test]
fn no_wakeup_lost_under_bursts_with_fence_producer() {
    lost_wakeup_stress("no_wakeup_lost_under_bursts_with_fence_producer", "fence");
}

// ---------------------------------------------------------------------------------------
// Cancellation: waits inside `tokio::select!` that keep losing to a timer.

#[test]
fn select_cancellation_loses_nothing_and_leaks_no_registration() {
    const TOTAL: u64 = 3_000;
    let dir = Dir::new("select");
    let (path_a, path_b) = (dir.0.join("a"), dir.0.join("b"));
    let mut producer_a = RingProducer::<Record>::create(&path_a, 1 << 14).unwrap();
    let mut producer_b = RingProducer::<u64>::create(&path_b, 1 << 14).unwrap();
    let mut a = RingConsumer::<Record>::attach(&path_a).unwrap();
    let mut b = RingConsumer::<u64>::attach(&path_b).unwrap();
    let mut single = AsyncRingConsumer::<u64>::attach(&path_b)
        .unwrap()
        .with_spins(0);
    let observer_a = RingConsumer::<Record>::attach(&path_a).unwrap();
    let observer_b = RingConsumer::<u64>::attach(&path_b).unwrap();

    let writer = std::thread::spawn(move || {
        let mut gaps = Rng(0x2545_F491_4F6C_DD1D);
        for seq in 1..=TOTAL {
            std::thread::sleep(Duration::from_micros(gaps.next() % 3_000));
            if seq % 2 == 0 {
                producer_a.push(&Record::new(seq / 2));
            } else {
                producer_b.push(&seq);
            }
        }
    });

    let (mut next_a, mut next_b, mut next_single) = (1u64, 1u64, 1u64);
    let (mut timer_wins, mut wake_wins) = (0u64, 0u64);
    let rt = runtime();
    rt.block_on(async {
        let mut notifier = FutexNotifier::new().unwrap();
        let mut ticks = Rng(0x0123_4567_89AB_CDEF);
        while next_a <= TOTAL / 2 || next_b <= TOTAL {
            let pause = Duration::from_micros(ticks.next() % 2_000);
            tokio::select! {
                woken = notifier.wait([&mut a, &mut b]) => {
                    woken.unwrap();
                    wake_wins += 1;
                }
                received = single.recv() => {
                    assert_eq!(received.unwrap(), next_single);
                    next_single += 2;
                }
                _ = tokio::time::sleep(pause) => {
                    timer_wins += 1;
                    // Both cancelled waits gave their registrations back.
                    assert_eq!(sleepers(&observer_a), 0);
                    assert_eq!(sleepers(&observer_b), 0);
                }
            }
            while let Some(record) = a.try_recv() {
                record.assert_valid(next_a);
                next_a += 1;
            }
            while let Some(value) = b.try_recv() {
                assert_eq!(value, next_b);
                next_b += 2;
            }
        }
    });
    writer.join().unwrap();
    while let Some(value) = single.try_recv() {
        assert_eq!(value, next_single);
        next_single += 2;
    }
    assert_eq!(next_single, TOTAL + 1);
    assert_eq!(
        (a.lapped_count(), b.lapped_count(), single.lapped_count()),
        (0, 0, 0)
    );
    assert_eq!(sleepers(&observer_a), 0);
    assert_eq!(sleepers(&observer_b), 0);
    eprintln!("select: {timer_wins} waits cancelled by the timer, {wake_wins} ended by a wake-up");
    assert!(
        timer_wins > 100,
        "the timer branch rarely won: {timer_wins}"
    );
    assert!(wake_wins > 100, "wake-ups rarely won: {wake_wins}");
}

// ---------------------------------------------------------------------------------------
// One wait over two rings of different record types.

#[test]
fn one_wait_wakes_on_either_of_two_rings() {
    let dir = Dir::new("two");
    let (path_m, path_o) = (dir.0.join("market"), dir.0.join("orders"));
    let mut market_out = RingProducer::<Record>::create(&path_m, 1024).unwrap();
    let mut orders_out = RingProducer::<[u64; 32]>::create(&path_o, 1024).unwrap();
    let mut market = RingConsumer::<Record>::attach(&path_m).unwrap();
    let mut orders = RingConsumer::<[u64; 32]>::attach(&path_o).unwrap();
    let observer = RingConsumer::<Record>::attach(&path_m).unwrap();
    let rounds = 400u64;
    // Records the reader has taken; it sleeps again only after taking every one published.
    let progress = std::sync::Arc::new(AtomicU64::new(0));
    let read = progress.clone();
    let writer = std::thread::spawn(move || {
        let mut pick = Rng(0x5851_F42D_4C95_7F2D);
        let mut log = Vec::with_capacity(rounds as usize);
        for seq in 1..=rounds {
            // Publish only once the reader has taken the previous record and sleeps on both
            // rings again, so each publish must wake it.
            let deadline = Instant::now() + NO_WAKE;
            while read.load(Ordering::SeqCst) < seq - 1 || sleepers(&observer) == 0 {
                assert!(Instant::now() < deadline, "reader did not go to sleep");
                std::hint::spin_loop();
            }
            std::thread::sleep(Duration::from_micros(200));
            let on_market = pick.next().is_multiple_of(2);
            if on_market {
                market_out.push(&Record::new(seq));
            } else {
                orders_out.push(&[seq; 32]);
            }
            log.push(on_market);
        }
        log
    });
    let rt = runtime();
    let mut seen = Vec::new();
    rt.block_on(async {
        let mut notifier = FutexNotifier::new().unwrap();
        while (seen.len() as u64) < rounds {
            tokio::time::timeout(NO_WAKE, notifier.wait([&mut market, &mut orders]))
                .await
                .expect("a publish did not wake the two-ring wait")
                .unwrap();
            while let Some(record) = market.try_recv() {
                assert_eq!(record.check, Record::new(record.seq).check);
                seen.push((record.seq, true));
            }
            while let Some(order) = orders.try_recv() {
                seen.push((order[0], false));
            }
            progress.store(seen.len() as u64, Ordering::SeqCst);
        }
    });
    let log = writer.join().unwrap();
    let expected: Vec<(u64, bool)> = log
        .iter()
        .enumerate()
        .map(|(i, &m)| (i as u64 + 1, m))
        .collect();
    assert_eq!(seen, expected);
    assert!(log.iter().any(|&m| m) && log.iter().any(|&m| !m));
}

// ---------------------------------------------------------------------------------------
// Idle consumers sleep in the kernel: no CPU time, no wake-ups.

const IDLE_CONSUMERS: usize = 8;
const IDLE: Duration = Duration::from_secs(2);

fn rusage() -> (u64, u64) {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) };
    let cpu_us = |t: libc::timeval| t.tv_sec as u64 * 1_000_000 + t.tv_usec as u64;
    (
        cpu_us(ru.ru_utime) + cpu_us(ru.ru_stime),
        (ru.ru_nvcsw + ru.ru_nivcsw) as u64,
    )
}

#[test]
fn idle_consumers_use_no_cpu() {
    if let Some(dir) = env::<PathBuf>("RF_DIR") {
        let id: usize = env("RF_ID").unwrap();
        let shared = Shared::open(&dir.join("shared"));
        let mode = if id.is_multiple_of(2) {
            "async"
        } else {
            "blocking"
        };
        let mut reader = Reader::attach(mode, &dir.join("ring"));
        if let Reader::Async(boxed) = &mut reader {
            let (rt, c) = &mut **boxed;
            // Create the io_uring before measuring: a wait on an already published record.
            rt.block_on(async { c.wait().await.unwrap() });
            assert!(c.try_recv().is_some());
        } else {
            reader.recv(1);
        }
        let (cpu0, switches0) = rusage();
        shared.at(IDLE_CONSUMERS).fetch_add(1, Ordering::SeqCst);
        reader.recv(2);
        let (cpu1, switches1) = rusage();
        shared.at(id * 2).store(cpu1 - cpu0, Ordering::SeqCst);
        shared
            .at(id * 2 + 1)
            .store(switches1 - switches0, Ordering::SeqCst);
        return;
    }

    let dir = Dir::new("idle");
    let ring = dir.0.join("ring");
    let mut producer = RingProducer::<Record>::create(&ring, 64).unwrap();
    producer.push(&Record::new(1));
    let observer = RingConsumer::<Record>::attach(&ring).unwrap();
    let shared = Shared::create(&dir.0.join("shared"), IDLE_CONSUMERS * 2 + 1);
    let mut kids = Children::default();
    for id in 0..IDLE_CONSUMERS {
        kids.spawn(
            "idle_consumers_use_no_cpu",
            &[
                ("RF_DIR", dir.0.display().to_string()),
                ("RF_ID", id.to_string()),
            ],
        );
    }
    wait_until(
        Duration::from_secs(60),
        &mut kids,
        || {
            shared.at(IDLE_CONSUMERS).load(Ordering::SeqCst) == IDLE_CONSUMERS as u64
                && sleepers(&observer) == IDLE_CONSUMERS as u32
        },
        || "consumers did not go to sleep".into(),
    );
    std::thread::sleep(IDLE);
    producer.push(&Record::new(2));
    kids.wait_success(Duration::from_secs(30));
    for id in 0..IDLE_CONSUMERS {
        let (cpu_us, switches) = (
            shared.at(id * 2).load(Ordering::SeqCst),
            shared.at(id * 2 + 1).load(Ordering::SeqCst),
        );
        eprintln!(
            "consumer {id} ({}): {cpu_us} us CPU and {switches} context switches over {IDLE:?} idle",
            if id % 2 == 0 { "async" } else { "blocking" }
        );
        // A 1 ms polling loop would show about 2000 switches and several ms of CPU here.
        assert!(
            cpu_us < 20_000,
            "consumer {id} used {cpu_us} us of CPU while idle"
        );
        assert!(
            switches < 50,
            "consumer {id} woke {switches} times while idle"
        );
    }
}

// ---------------------------------------------------------------------------------------
// Kernel features blocked the way container profiles block them are reported, not hidden.

/// Makes `nr` fail with `EPERM` in this process, as a seccomp profile would.
fn block_syscall(nr: libc::c_long) {
    const BPF_LD_W_ABS: u16 = 0x20;
    const BPF_JMP_JEQ_K: u16 = 0x15;
    const BPF_RET_K: u16 = 0x06;
    const SECCOMP_RET_ALLOW: u32 = 0x7fff_0000;
    const SECCOMP_RET_ERRNO: u32 = 0x0005_0000;
    let mut filter = [
        libc::sock_filter {
            code: BPF_LD_W_ABS,
            jt: 0,
            jf: 0,
            k: 0,
        },
        libc::sock_filter {
            code: BPF_JMP_JEQ_K,
            jt: 0,
            jf: 1,
            k: nr as u32,
        },
        libc::sock_filter {
            code: BPF_RET_K,
            jt: 0,
            jf: 0,
            k: SECCOMP_RET_ERRNO | libc::EPERM as u32,
        },
        libc::sock_filter {
            code: BPF_RET_K,
            jt: 0,
            jf: 0,
            k: SECCOMP_RET_ALLOW,
        },
    ];
    let program = libc::sock_fprog {
        len: filter.len() as u16,
        filter: filter.as_mut_ptr(),
    };
    let (one, zero): (libc::c_ulong, libc::c_ulong) = (1, 0);
    unsafe {
        assert_eq!(
            libc::prctl(libc::PR_SET_NO_NEW_PRIVS, one, zero, zero, zero),
            0
        );
        let mode = libc::SECCOMP_MODE_FILTER as libc::c_ulong;
        assert_eq!(
            libc::prctl(
                libc::PR_SET_SECCOMP,
                mode,
                &program as *const libc::sock_fprog
            ),
            0
        );
    }
}

fn run_blocked_child(test: &str) {
    let mut kids = Children::default();
    kids.spawn(test, &[("RF_CHILD", "1".into())]);
    kids.wait_success(Duration::from_secs(60));
}

#[test]
fn blocked_io_uring_is_reported_and_blocking_receives_still_work() {
    if env::<String>("RF_CHILD").is_none() {
        return run_blocked_child("blocked_io_uring_is_reported_and_blocking_receives_still_work");
    }
    block_syscall(libc::SYS_io_uring_setup);
    let err = check_support().unwrap_err();
    let text = err.to_string();
    assert!(
        matches!(err, RingfireError::NotifyUnavailable(_)),
        "{err:?}"
    );
    assert!(
        text.contains("io_uring_setup failed") && text.contains("seccomp"),
        "{text}"
    );

    let dir = Dir::new("seccomp-uring");
    let ring = dir.0.join("ring");
    let mut producer = RingProducer::<u64>::create(&ring, 8).unwrap();
    assert!(matches!(
        AsyncRingConsumer::<u64>::attach(&ring),
        Err(RingfireError::NotifyUnavailable(_))
    ));
    runtime().block_on(async {
        assert!(matches!(
            FutexNotifier::new(),
            Err(RingfireError::NotifyUnavailable(_))
        ));
    });
    let mut consumer = RingConsumer::<u64>::attach(&ring).unwrap();
    let writer = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(20));
        producer.push(&5);
    });
    let start = Instant::now();
    assert!(matches!(
        consumer.recv_timeout(CONSUMER_TIMEOUT),
        RecvStatus::Ok(5)
    ));
    assert!(start.elapsed() < NO_WAKE);
    writer.join().unwrap();
}

#[test]
fn blocked_io_uring_register_is_reported() {
    if env::<String>("RF_CHILD").is_none() {
        return run_blocked_child("blocked_io_uring_register_is_reported");
    }
    // io_uring_setup still works, but the operation probe cannot run.
    block_syscall(libc::SYS_io_uring_register);
    let text = check_support().unwrap_err().to_string();
    assert!(text.contains("IORING_REGISTER_PROBE failed"), "{text}");
}

#[test]
fn blocked_membarrier_is_reported_and_producers_fall_back_to_a_fence() {
    if env::<String>("RF_CHILD").is_none() {
        return run_blocked_child(
            "blocked_membarrier_is_reported_and_producers_fall_back_to_a_fence",
        );
    }
    block_syscall(libc::SYS_membarrier);
    let text = check_support().unwrap_err().to_string();
    assert!(text.contains("membarrier"), "{text}");

    // Producer and consumer in one process without membarrier: the producer's fence and
    // the sleeper's fence alone keep every wake-up.
    let dir = Dir::new("seccomp-membarrier");
    let (fwd, rev) = (dir.0.join("fwd"), dir.0.join("rev"));
    let mut out_fwd = RingProducer::<u64>::create(&fwd, 1024).unwrap();
    let mut out_rev = RingProducer::<u64>::create(&rev, 1024).unwrap();
    let mut in_fwd = RingConsumer::<u64>::attach(&fwd).unwrap();
    let mut in_rev = RingConsumer::<u64>::attach(&rev).unwrap();
    let rounds = 20_000u64;
    let echo = std::thread::spawn(move || {
        for i in 0..rounds {
            assert!(matches!(in_fwd.recv_timeout(CONSUMER_TIMEOUT), RecvStatus::Ok(v) if v == i));
            out_rev.push(&i);
        }
    });
    let start = Instant::now();
    for i in 0..rounds {
        out_fwd.push(&i);
        assert!(matches!(in_rev.recv_timeout(CONSUMER_TIMEOUT), RecvStatus::Ok(v) if v == i));
    }
    echo.join().unwrap();
    assert!(
        start.elapsed() < NO_WAKE * 2,
        "a wake-up was lost: {:?}",
        start.elapsed()
    );
}

#[test]
fn failing_syscalls_fail_waits_without_leaking_registrations() {
    if env::<String>("RF_CHILD").is_none() {
        return run_blocked_child("failing_syscalls_fail_waits_without_leaking_registrations");
    }
    let dir = Dir::new("seccomp-enter");
    let ring = dir.0.join("ring");
    let _producer = RingProducer::<u64>::create(&ring, 8).unwrap();
    let mut consumer = RingConsumer::<u64>::attach(&ring).unwrap();
    runtime().block_on(async {
        let mut notifier = FutexNotifier::new().unwrap();
        block_syscall(libc::SYS_eventfd2);
        assert!(matches!(FutexNotifier::new(), Err(RingfireError::Io(_))));
        // A wait that cannot be submitted fails at once and withdraws its registration.
        block_syscall(libc::SYS_io_uring_enter);
        let err = notifier.wait([&mut consumer]).await.unwrap_err();
        assert!(matches!(err, RingfireError::Io(_)), "{err:?}");
        assert_eq!(sleepers(&consumer), 0);
    });
}
