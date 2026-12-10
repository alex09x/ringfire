/*
 * ringfire — Lock-free shared-memory IPC ring buffer for Linux
 * Copyright (c) 2026 Alexander Panasenko
 *
 * Contact: alex@prod.codes
 * Author: https://prod.codes/about/
 * Project: https://github.com/alex09x/ringfire
 * SPDX-License-Identifier: MIT OR Apache-2.0
 */

use std::sync::atomic::{compiler_fence, fence, AtomicBool, AtomicU32, Ordering};
use std::time::Duration;
use crate::header::{RingHeader, FLAG_NOTIFIES_WAITERS};

/// A ring a consumer can sleep on: its header and the sequence the consumer reads next.
///
/// Implemented by [`RingConsumer`](crate::RingConsumer) and, with the `tokio` feature,
/// [`AsyncRingConsumer`](crate::AsyncRingConsumer). Wrapper types can implement it by
/// delegating to the consumer they hold. `Send`, so waits can run in spawned tasks.
pub trait WaitTarget: Send {
    /// Header of the ring being waited on.
    fn ring_header(&self) -> &RingHeader;
    /// Sequence number of the next message this consumer will read.
    fn next_sequence(&self) -> u64;
}

/// True once a message with sequence `cursor` or later has been published.
#[inline]
pub(crate) fn published(header: &RingHeader, cursor: u64) -> bool {
    header.write_seq.load(Ordering::Acquire) >= cursor
}

/// Registration of one sleeping consumer in a ring's `waiting_consumers`; undone on drop.
pub(crate) struct Sleeper<'a> {
    header: &'a RingHeader,
    /// Futex value read before registering: a wake-up after it makes the sleep return.
    pub(crate) futex_val: u32,
}

impl<'a> Sleeper<'a> {
    /// Registers as a sleeper. Call [`sleep_barrier`] and re-check the ring before sleeping.
    #[inline]
    pub(crate) fn register(header: &'a RingHeader) -> Self {
        Self { header, futex_val: register_sleeper(header) }
    }
}

impl Drop for Sleeper<'_> {
    #[inline]
    fn drop(&mut self) {
        unregister_sleeper(self.header);
    }
}

/// Counts the caller in `waiting_consumers` and returns the futex value to sleep on.
/// Must be balanced by [`unregister_sleeper`].
#[inline]
pub(crate) fn register_sleeper(header: &RingHeader) -> u32 {
    let futex_val = header.futex_word.load(Ordering::Acquire);
    header.waiting_consumers.fetch_add(1, Ordering::SeqCst);
    futex_val
}

#[inline]
pub(crate) fn unregister_sleeper(header: &RingHeader) {
    header.waiting_consumers.fetch_sub(1, Ordering::SeqCst);
}

/// Full barrier between registering as a sleeper and re-checking `write_seq`.
///
/// Pairs with [`wake_futex`]: either the producer's last publish is visible after it, or the
/// producer's next check of `waiting_consumers` sees the registration and wakes the sleeper.
/// The local fence covers producers that publish behind a full fence; `membarrier` covers
/// producers that registered for the asymmetric barrier and publish behind a compiler fence.
#[inline]
pub(crate) fn sleep_barrier() {
    fence(Ordering::SeqCst);
    producer_barrier();
}

/// Sleeps until a message at or after `cursor` is published, a wake-up arrives, or `timeout`
/// elapses. Rings whose producer does not wake sleepers ([`FLAG_NOTIFIES_WAITERS`] unset)
/// sleep at most [`FutexWait::SAFETY_TIMEOUT`] at a time.
pub(crate) fn sleep_for_publish(header: &RingHeader, cursor: u64, timeout: Duration) {
    if published(header, cursor) {
        return;
    }
    let sleeper = Sleeper::register(header);
    sleep_barrier();
    if published(header, cursor) {
        return;
    }
    let limit = if header.flags & FLAG_NOTIFIES_WAITERS != 0 {
        timeout
    } else {
        timeout.min(FutexWait::SAFETY_TIMEOUT)
    };
    sys_futex_wait(&header.futex_word, sleeper.futex_val, Some(limit));
}

/// Strategy used by consumers to wait when the ring buffer has no new messages.
pub trait WaitStrategy: Send {
    /// Wait for a new message to become available.
    fn wait(&mut self, header: &RingHeader, cursor: u64);
    /// Reset internal state after a message was successfully received.
    fn reset(&mut self);
}

/// Ultra-low-latency spin polling using `core::hint::spin_loop()`.
/// Continuously polls, consuming a CPU core while waiting; latency depends on the workload.
#[derive(Debug, Default, Clone, Copy)]
pub struct BusySpin;

impl BusySpin {
    pub fn new() -> Self {
        Self
    }
}

impl WaitStrategy for BusySpin {
    #[inline]
    fn wait(&mut self, _header: &RingHeader, _cursor: u64) {
        core::hint::spin_loop();
    }

    #[inline]
    fn reset(&mut self) {}
}

/// Adaptive backoff strategy: spins for a configurable number of iterations,
/// then yields the CPU time-slice to other OS threads.
#[derive(Debug, Clone, Copy)]
pub struct YieldBackoff {
    spins: u32,
    max_spins: u32,
}

impl Default for YieldBackoff {
    fn default() -> Self {
        Self::new(64)
    }
}

impl YieldBackoff {
    pub fn new(max_spins: u32) -> Self {
        Self {
            spins: 0,
            max_spins,
        }
    }
}

impl WaitStrategy for YieldBackoff {
    #[inline]
    fn wait(&mut self, _header: &RingHeader, _cursor: u64) {
        if self.spins < self.max_spins {
            self.spins += 1;
            core::hint::spin_loop();
        } else {
            std::thread::yield_now();
        }
    }

    #[inline]
    fn reset(&mut self) {
        self.spins = 0;
    }
}

/// Futex-based wait strategy that sleeps in the kernel when idle.
/// Spins briefly (adaptive fast-path) before putting the calling thread to sleep in the kernel.
///
/// Lost wake-ups are prevented with an asymmetric barrier: producers keep a barrier-free
/// hot path, and a consumer about to sleep issues `membarrier(GLOBAL_EXPEDITED)` (Linux
/// 4.16+), which forces a full barrier on every producer process. A producer that cannot
/// register for it (old kernel, seccomp) publishes behind a full fence instead. Each sleep
/// lasts at most `timeout` (`None` means [`FutexWait::SAFETY_TIMEOUT`]); on rings whose
/// producer never wakes sleepers (the Python producer, releases before 0.6) at most
/// [`FutexWait::SAFETY_TIMEOUT`].
#[derive(Debug, Clone, Copy)]
pub struct FutexWait {
    spins: u32,
    spin_limit: u32,
    timeout: Option<Duration>,
}

impl Default for FutexWait {
    fn default() -> Self {
        Self::new(32, Some(Duration::from_millis(50)))
    }
}

impl FutexWait {
    /// Upper bound on a single sleep when no explicit timeout is configured.
    pub const SAFETY_TIMEOUT: Duration = Duration::from_millis(10);

    pub fn new(spin_limit: u32, timeout: Option<Duration>) -> Self {
        Self {
            spins: 0,
            spin_limit,
            timeout,
        }
    }
}

impl WaitStrategy for FutexWait {
    #[inline]
    fn wait(&mut self, header: &RingHeader, cursor: u64) {
        if self.spins < self.spin_limit {
            self.spins += 1;
            core::hint::spin_loop();
            return;
        }
        sleep_for_publish(header, cursor, self.timeout.unwrap_or(Self::SAFETY_TIMEOUT));
    }

    #[inline]
    fn reset(&mut self) {
        self.spins = 0;
    }
}

/// Wakes up to `count` consumers sleeping on the ring (`i32::MAX`: all of them).
/// Called by the producer after publishing; costs no system call while nobody sleeps.
#[inline]
pub fn wake_futex(header: &RingHeader, count: i32) {
    if PRODUCER_MEMBARRIER.load(Ordering::Relaxed) {
        // Light side of the asymmetric barrier: keep the compiler from hoisting this load
        // above the publish; the CPU-level ordering comes from the consumer's `membarrier`.
        compiler_fence(Ordering::SeqCst);
    } else {
        // Not registered for the asymmetric barrier: order the publish before the load of
        // `waiting_consumers` here (StoreLoad), pairing with the sleeper's own fence.
        fence(Ordering::SeqCst);
    }
    if header.waiting_consumers.load(Ordering::Relaxed) > 0 {
        header.futex_word.fetch_add(1, Ordering::Release);
        sys_futex_wake(&header.futex_word, count);
    }
}

#[cfg(target_os = "linux")]
fn sys_futex_wait(addr: &AtomicU32, val: u32, timeout: Option<Duration>) {
    let timespec = timeout.map(|d| libc::timespec {
        tv_sec: d.as_secs() as libc::time_t,
        tv_nsec: d.subsec_nanos() as libc::c_long,
    });
    let ts_ptr = timespec
        .as_ref()
        .map_or(std::ptr::null(), |ts| ts as *const _);

    unsafe {
        libc::syscall(
            libc::SYS_futex,
            addr as *const AtomicU32 as *const u32,
            libc::FUTEX_WAIT,
            val,
            ts_ptr,
            std::ptr::null::<u32>(),
            0u32,
        );
    }
}

#[cfg(target_os = "linux")]
fn sys_futex_wake(addr: &AtomicU32, count: i32) {
    unsafe {
        libc::syscall(
            libc::SYS_futex,
            addr as *const AtomicU32 as *const u32,
            libc::FUTEX_WAKE,
            count,
            std::ptr::null::<libc::timespec>(),
            std::ptr::null::<u32>(),
            0u32,
        );
    }
}

#[cfg(all(feature = "tokio", target_os = "linux"))]
const MEMBARRIER_CMD_QUERY: libc::c_long = 0;
#[cfg(target_os = "linux")]
const MEMBARRIER_CMD_GLOBAL_EXPEDITED: libc::c_long = 1 << 1;
#[cfg(target_os = "linux")]
const MEMBARRIER_CMD_REGISTER_GLOBAL_EXPEDITED: libc::c_long = 1 << 2;

/// This process registered for the asymmetric barrier, so [`wake_futex`] may skip its fence.
static PRODUCER_MEMBARRIER: AtomicBool = AtomicBool::new(false);

/// Registers this process as a producer for the consumers' asymmetric barrier.
/// Idempotent. If registration fails (old kernel, seccomp), [`wake_futex`] uses a full fence.
#[cfg(target_os = "linux")]
pub(crate) fn register_producer_barrier() {
    static REGISTER: std::sync::Once = std::sync::Once::new();
    REGISTER.call_once(|| {
        let ret = unsafe {
            libc::syscall(libc::SYS_membarrier, MEMBARRIER_CMD_REGISTER_GLOBAL_EXPEDITED, 0, 0)
        };
        PRODUCER_MEMBARRIER.store(ret == 0, Ordering::Relaxed);
    });
}

/// Whether this process can issue `membarrier(GLOBAL_EXPEDITED)`, the consumer side of the
/// asymmetric barrier. Without it a registered producer could miss a consumer going to sleep.
#[cfg(all(feature = "tokio", target_os = "linux"))]
pub(crate) fn sleep_barrier_available() -> bool {
    static AVAILABLE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *AVAILABLE.get_or_init(|| {
        let commands = unsafe { libc::syscall(libc::SYS_membarrier, MEMBARRIER_CMD_QUERY, 0, 0) };
        commands >= 0 && commands & MEMBARRIER_CMD_GLOBAL_EXPEDITED != 0
    })
}

/// Heavy side of the asymmetric barrier: a full memory barrier on every running thread of
/// every registered producer process.
#[cfg(target_os = "linux")]
#[inline]
fn producer_barrier() {
    unsafe {
        libc::syscall(libc::SYS_membarrier, MEMBARRIER_CMD_GLOBAL_EXPEDITED, 0, 0);
    }
}

// On other targets ringfire calls neither futex nor `membarrier`. The crate compiles there so
// dependents can be type-checked, and these stand-ins keep it from blocking or panicking: a
// sleep is a yield (callers re-check the ring and loop), a wake-up has nobody to wake, and
// the producer never registers, so `wake_futex` always fences and pairs with `sleep_barrier`.

#[cfg(not(target_os = "linux"))]
fn sys_futex_wait(_addr: &AtomicU32, _val: u32, _timeout: Option<Duration>) {
    std::thread::yield_now();
}

#[cfg(not(target_os = "linux"))]
fn sys_futex_wake(_addr: &AtomicU32, _count: i32) {}

#[cfg(not(target_os = "linux"))]
pub(crate) fn register_producer_barrier() {}

#[cfg(not(target_os = "linux"))]
#[inline]
fn producer_barrier() {}
