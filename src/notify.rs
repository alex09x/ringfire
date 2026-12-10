/*
 * ringfire — Lock-free shared-memory IPC ring buffer for Linux
 * Copyright (c) 2026 Alexander Panasenko
 *
 * Contact: alex@prod.codes
 * Author: https://prod.codes/about/
 * Project: https://github.com/alex09x/ringfire
 * SPDX-License-Identifier: MIT OR Apache-2.0
 */

//! Wake-up notifications for async consumers: io_uring futex waits (Linux 6.7+).
//!
//! A [`FutexNotifier`] owns one io_uring with an eventfd registered on it, and Tokio's
//! reactor watches the eventfd through [`AsyncFd`](tokio::io::unix::AsyncFd). A wait counts the task as a sleeper on
//! every ring it watches, re-checks the rings behind the sleeper barrier, submits one
//! `IORING_OP_FUTEX_WAITV` over their futex words and returns `Pending`. The producer's
//! `FUTEX_WAKE` completes the operation, io_uring signals the eventfd, and the task runs
//! again. No thread blocks in the kernel and nothing polls.
//!
//! On other targets the API is the same, but [`check_support`] and [`FutexNotifier::new`]
//! always fail with [`RingfireError::NotifyUnavailable`].
//!
//! One wait can watch rings of different record types:
//!
//! ```no_run
//! # async fn run() -> ringfire::Result<()> {
//! use ringfire::{FutexNotifier, RecvStatus, RingConsumer};
//!
//! let mut market = RingConsumer::<[u64; 8]>::attach_latest("/dev/shm/market.shm")?;
//! let mut orders = RingConsumer::<[u64; 32]>::attach("/dev/shm/orders.shm")?;
//! let mut notifier = FutexNotifier::new()?;
//! let mut timer = tokio::time::interval(std::time::Duration::from_secs(1));
//! loop {
//!     tokio::select! {
//!         woken = notifier.wait([&mut market, &mut orders]) => {
//!             woken?;
//!             while let RecvStatus::Ok(_) | RecvStatus::Lapped { .. } = market.recv_status() {}
//!             while let RecvStatus::Ok(_) | RecvStatus::Lapped { .. } = orders.recv_status() {}
//!         }
//!         _ = timer.tick() => { /* the producer has been silent for a while */ }
//!     }
//! }
//! # }
//! ```

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::error::{Result, RingfireError};
use crate::header::{FLAG_NOTIFIES_WAITERS, RingHeader};
use crate::wait::WaitTarget;

#[cfg(target_os = "linux")]
use {
    crate::wait::{
        published, register_sleeper, sleep_barrier, sleep_barrier_available, unregister_sleeper,
    },
    io_uring::{IoUring, opcode, types},
    std::io,
    std::os::fd::{AsRawFd, FromRawFd, OwnedFd},
    std::sync::OnceLock,
    tokio::io::{Interest, unix::AsyncFd},
};

// Other targets keep this module's API, but a notifier cannot be created there.
#[cfg(not(target_os = "linux"))]
mod unsupported;
#[cfg(not(target_os = "linux"))]
pub(crate) use unsupported::WaitState;
#[cfg(not(target_os = "linux"))]
pub use unsupported::{FutexNotifier, check_support};

/// Most rings one wait can watch (the kernel's `FUTEX_WAITV_MAX`).
pub const MAX_WAIT_TARGETS: usize = 128;

/// `futex2` flag: 32-bit futex word, shared between processes (no `FUTEX2_PRIVATE`).
#[cfg(target_os = "linux")]
const FUTEX2_SIZE_U32: u32 = 0x02;
#[cfg(target_os = "linux")]
const QUEUE_ENTRIES: u32 = 8;
#[cfg(target_os = "linux")]
const CANCEL_USER_DATA: u64 = u64::MAX;

/// Checks once per process that io_uring futex waits and the sleeper barrier work here.
///
/// The error names the cause: `membarrier` missing, `io_uring_setup` refused (kernel
/// without io_uring, `kernel.io_uring_disabled`, or a seccomp profile such as Docker's
/// default), or a kernel older than 6.7 without `IORING_OP_FUTEX_WAITV`. Call it at start-up
/// to fail before going live; [`FutexNotifier::new`] and
/// [`AsyncRingConsumer::attach`](crate::AsyncRingConsumer::attach) run the same check.
#[cfg(target_os = "linux")]
pub fn check_support() -> Result<()> {
    static SUPPORT: OnceLock<std::result::Result<(), String>> = OnceLock::new();
    SUPPORT
        .get_or_init(|| probe().map(drop))
        .clone()
        .map_err(RingfireError::NotifyUnavailable)
}

/// Creates an io_uring and checks that it accepts the operations a wait uses.
#[cfg(target_os = "linux")]
fn probe() -> std::result::Result<IoUring, String> {
    if !sleep_barrier_available() {
        return Err(
            "membarrier(MEMBARRIER_CMD_GLOBAL_EXPEDITED) is unavailable (Linux 4.16+ \
                    needed, or blocked by seccomp), so a producer could miss a consumer going \
                    to sleep"
                .into(),
        );
    }
    let ring = IoUring::new(QUEUE_ENTRIES).map_err(|e| {
        format!(
            "io_uring_setup failed ({e}): io_uring is disabled (sysctl kernel.io_uring_disabled), \
             missing from this kernel, or blocked by a seccomp profile such as Docker's default"
        )
    })?;
    let mut ops = io_uring::Probe::new();
    ring.submitter()
        .register_probe(&mut ops)
        .map_err(|e| format!("IORING_REGISTER_PROBE failed ({e})"))?;
    require_ops(&|code| ops.is_supported(code))?;
    Ok(ring)
}

/// Fails unless the kernel supports every io_uring operation a wait uses.
#[cfg(target_os = "linux")]
fn require_ops(is_supported: &dyn Fn(u8) -> bool) -> std::result::Result<(), String> {
    for (code, name) in [
        (opcode::FutexWaitV::CODE, "IORING_OP_FUTEX_WAITV"),
        (opcode::AsyncCancel::CODE, "IORING_OP_ASYNC_CANCEL"),
    ] {
        if !is_supported(code) {
            let release = std::fs::read_to_string("/proc/sys/kernel/osrelease").unwrap_or_default();
            return Err(format!(
                "the kernel does not support {name}; io_uring futex waits need Linux 6.7 or newer \
                 (running {})",
                release.trim()
            ));
        }
    }
    Ok(())
}

/// Fails unless the ring's producer wakes sleeping consumers ([`FLAG_NOTIFIES_WAITERS`]).
pub(crate) fn check_ring(header: &RingHeader) -> Result<()> {
    if header.flags & FLAG_NOTIFIES_WAITERS == 0 {
        return Err(RingfireError::NotifyUnavailable(
            "the ring's producer does not wake sleeping consumers (FLAG_NOTIFIES_WAITERS unset: \
             the Python producer or a ringfire release before 0.6)"
                .into(),
        ));
    }
    Ok(())
}

/// Fails if a wait over `targets` could sleep through a publish.
#[cfg(target_os = "linux")]
fn check_targets(targets: &[&mut dyn WaitTarget]) -> Result<()> {
    if targets.is_empty() || targets.len() > MAX_WAIT_TARGETS {
        return Err(RingfireError::Unsupported(
            "a wait watches between 1 and 128 rings",
        ));
    }
    targets.iter().try_for_each(|t| check_ring(t.ring_header()))
}

#[cfg(target_os = "linux")]
fn any_published(targets: &[&mut dyn WaitTarget]) -> bool {
    targets
        .iter()
        .any(|t| published(t.ring_header(), t.next_sequence()))
}

fn headers<'h>(targets: &'h [&mut dyn WaitTarget]) -> impl Iterator<Item = &'h RingHeader> {
    targets.iter().map(|t| t.ring_header())
}

/// One io_uring and eventfd that turn producer wake-ups into Tokio task wake-ups.
///
/// Create one per task that waits (it is `Send`, not shareable: a wait takes `&mut self`).
/// Waits are futures that are safe to drop at any point, e.g. as a `tokio::select!` branch:
/// dropping one cancels its kernel operation and removes its sleeper registrations, and
/// a message published meanwhile is seen by the next wait.
#[cfg(target_os = "linux")]
pub struct FutexNotifier {
    ring: IoUring,
    eventfd: AsyncFd<OwnedFd>,
    /// Futex vector of the wait being submitted; the kernel copies it at submission.
    futexv: Vec<types::FutexWaitV>,
    next_user_data: u64,
}

#[cfg(target_os = "linux")]
impl std::fmt::Debug for FutexNotifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FutexNotifier")
            .field("eventfd", &self.eventfd.as_raw_fd())
            .field("waits", &(self.next_user_data - 1))
            .finish()
    }
}

impl FutexNotifier {
    /// Creates the io_uring and eventfd. Must run inside a Tokio runtime with IO enabled.
    ///
    /// Fails with [`RingfireError::NotifyUnavailable`] where io_uring futex waits cannot be
    /// used (see [`check_support`]); nothing falls back to polling.
    #[cfg(target_os = "linux")]
    pub fn new() -> Result<Self> {
        if tokio::runtime::Handle::try_current().is_err() {
            return Err(RingfireError::NotifyUnavailable(
                "FutexNotifier::new must run inside a Tokio runtime".into(),
            ));
        }
        check_support()?;
        let ring = probe().map_err(RingfireError::NotifyUnavailable)?;
        let raw = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if raw < 0 {
            return Err(io::Error::last_os_error().into());
        }
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        ring.submitter().register_eventfd(fd.as_raw_fd())?;
        Ok(Self {
            ring,
            eventfd: AsyncFd::with_interest(fd, Interest::READABLE)?,
            futexv: Vec::with_capacity(2),
            next_user_data: 1,
        })
    }

    /// Waits until a message is published on any of `targets` (rings may hold different
    /// record types), then returns without reading it. Returns at once if one is already
    /// published. Can also return after a wake-up that left nothing to read; drain and wait
    /// again.
    ///
    /// ```ignore
    /// notifier.wait([&mut market, &mut orders]).await?;
    /// ```
    pub fn wait<'a, const N: usize>(
        &'a mut self,
        targets: [&'a mut dyn WaitTarget; N],
    ) -> Wait<'a, [&'a mut dyn WaitTarget; N]> {
        Wait::new(self, targets)
    }

    /// [`wait`](Self::wait) over a set of rings chosen at run time (at most
    /// [`MAX_WAIT_TARGETS`]).
    pub fn wait_vec<'a>(
        &'a mut self,
        targets: Vec<&'a mut dyn WaitTarget>,
    ) -> Wait<'a, Vec<&'a mut dyn WaitTarget>> {
        Wait::new(self, targets)
    }

    /// Submits `IORING_OP_FUTEX_WAITV` over `self.futexv` and returns its user data.
    #[cfg(target_os = "linux")]
    fn submit_wait(&mut self) -> Result<u64> {
        let user_data = self.next_user_data;
        self.next_user_data += 1;
        let entry = opcode::FutexWaitV::new(self.futexv.as_ptr(), self.futexv.len() as u32)
            .build()
            .user_data(user_data);
        // Every push is submitted at once, so the submission queue is empty here.
        unsafe { self.ring.submission().push(&entry) }
            .map_err(|_| io::Error::other("io_uring submission queue full"))?;
        self.ring.submit()?;
        Ok(user_data)
    }

    /// Asks the kernel to cancel the wait `user_data`; its completion is then ignored. Skips
    /// the request when the wait has already completed.
    #[cfg(target_os = "linux")]
    fn cancel(&mut self, user_data: u64) {
        // Completions of other waits are stale: only one wait per notifier is in progress.
        if self
            .ring
            .completion()
            .any(|cqe| cqe.user_data() == user_data)
        {
            return;
        }
        let entry = opcode::AsyncCancel::new(user_data)
            .build()
            .user_data(CANCEL_USER_DATA);
        if unsafe { self.ring.submission().push(&entry) }.is_ok() {
            let _ = self.ring.submit();
        }
    }

    /// Polls for the completion of wait `user_data`, discarding stale completions.
    #[cfg(target_os = "linux")]
    fn poll_completion(&mut self, cx: &mut Context<'_>, user_data: u64) -> Poll<Result<()>> {
        loop {
            let mut outcome = None;
            for cqe in self.ring.completion() {
                if cqe.user_data() == user_data {
                    outcome = Some(completion_result(cqe.result()));
                }
            }
            if let Some(result) = outcome {
                return Poll::Ready(result);
            }
            let mut guard = match self.eventfd.poll_read_ready(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(ready) => ready?,
            };
            // Reset the eventfd counter; a completion posted after this read signals again.
            let mut count = 0u64;
            unsafe {
                libc::read(guard.get_inner().as_raw_fd(), (&raw mut count).cast(), 8);
            }
            guard.clear_ready();
        }
    }
}

/// Woken (index), value already changed (`EAGAIN`), or cancelled by the kernel (the
/// submitting thread exited): in every case the caller re-checks its rings.
#[cfg(target_os = "linux")]
fn completion_result(res: i32) -> Result<()> {
    if res >= 0 || [libc::EAGAIN, libc::ECANCELED, libc::EINTR].contains(&-res) {
        Ok(())
    } else {
        Err(io::Error::from_raw_os_error(-res).into())
    }
}

/// Sleeper registration and kernel operation of one wait in progress.
///
/// While armed, the targets are counted in `waiting_consumers`, so they must stay mapped
/// and be passed unchanged to every call until the wait completes or [`disarm`] runs.
///
/// [`disarm`]: WaitState::disarm
#[cfg(target_os = "linux")]
#[derive(Debug, Default)]
pub(crate) struct WaitState {
    armed: Option<u64>,
}

#[cfg(target_os = "linux")]
impl WaitState {
    pub(crate) fn poll(
        &mut self,
        notifier: &mut FutexNotifier,
        cx: &mut Context<'_>,
        targets: &[&mut dyn WaitTarget],
    ) -> Poll<Result<()>> {
        if let Err(e) = check_targets(targets) {
            self.disarm(notifier, headers(targets));
            return Poll::Ready(Err(e));
        }
        if any_published(targets) {
            self.disarm(notifier, headers(targets));
            return Poll::Ready(Ok(()));
        }
        let user_data = match self.armed {
            Some(user_data) => user_data,
            None => {
                notifier.futexv.clear();
                for t in targets {
                    let header = t.ring_header();
                    let val = register_sleeper(header);
                    notifier.futexv.push(
                        types::FutexWaitV::new()
                            .val(u64::from(val))
                            .uaddr(header.futex_word.as_ptr() as u64)
                            .flags(FUTEX2_SIZE_U32),
                    );
                }
                sleep_barrier();
                if any_published(targets) {
                    headers(targets).for_each(unregister_sleeper);
                    return Poll::Ready(Ok(()));
                }
                match notifier.submit_wait() {
                    Ok(user_data) => *self.armed.insert(user_data),
                    Err(e) => {
                        headers(targets).for_each(unregister_sleeper);
                        return Poll::Ready(Err(e));
                    }
                }
            }
        };
        let result = std::task::ready!(notifier.poll_completion(cx, user_data));
        self.armed = None;
        headers(targets).for_each(unregister_sleeper);
        Poll::Ready(result)
    }

    /// Cancels the wait in progress, if any, and removes the sleeper registrations it holds
    /// on `headers` (the rings it was armed on).
    pub(crate) fn disarm<'h>(
        &mut self,
        notifier: &mut FutexNotifier,
        headers: impl IntoIterator<Item = &'h RingHeader>,
    ) {
        if let Some(user_data) = self.armed.take() {
            notifier.cancel(user_data);
            headers.into_iter().for_each(unregister_sleeper);
        }
    }
}

/// Future returned by [`FutexNotifier::wait`] and [`FutexNotifier::wait_vec`]: resolves when
/// one of its rings has a message to read. Dropping it cancels the wait.
#[must_use = "futures do nothing unless awaited"]
pub struct Wait<'a, S: AsRef<[&'a mut dyn WaitTarget]>> {
    notifier: &'a mut FutexNotifier,
    targets: S,
    state: WaitState,
}

impl<'a, S: AsRef<[&'a mut dyn WaitTarget]>> Wait<'a, S> {
    fn new(notifier: &'a mut FutexNotifier, targets: S) -> Self {
        Self {
            notifier,
            targets,
            state: WaitState::default(),
        }
    }
}

impl<'a, S: AsRef<[&'a mut dyn WaitTarget]> + Unpin> Future for Wait<'a, S> {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        let this = self.get_mut();
        this.state.poll(this.notifier, cx, this.targets.as_ref())
    }
}

impl<'a, S: AsRef<[&'a mut dyn WaitTarget]>> Drop for Wait<'a, S> {
    fn drop(&mut self) {
        self.state
            .disarm(self.notifier, headers(self.targets.as_ref()));
    }
}

#[cfg(all(test, target_os = "linux"))]
#[path = "../tests/unit/notify.rs"]
mod tests;
