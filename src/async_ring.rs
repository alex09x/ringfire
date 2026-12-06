/*
 * ringfire — Lock-free shared-memory IPC ring buffer for Linux
 * Copyright (c) 2026 Alexander Panasenko
 *
 * Contact: alex@prod.codes
 * Author: https://prod.codes/about/
 * Project: https://github.com/alex09x/ringfire
 * SPDX-License-Identifier: MIT OR Apache-2.0
 */

use std::path::Path;
use std::pin::Pin;
use std::task::{Context, Poll};
use futures_core::Stream;

use crate::error::Result;
use crate::header::RingHeader;
use crate::notify::{check_ring, check_support, FutexNotifier, WaitState};
use crate::spmc::{RecvStatus, RingConsumer};
use crate::wait::{published, WaitTarget};

/// Asynchronous `RingConsumer<T>` for the Tokio runtime, woken by the producer.
///
/// When the ring is empty the consumer spins briefly to catch the rest of a burst, then
/// sleeps on an io_uring futex wait (see [`FutexNotifier`]): no thread blocks, no timer
/// polls, and the producer's publish wakes the task. Every future is safe to drop, e.g. as
/// a `tokio::select!` branch; a message published meanwhile is read by the next call.
///
/// Needs Linux 6.7+ with io_uring allowed. [`attach`](Self::attach) fails with
/// [`RingfireError::NotifyUnavailable`](crate::RingfireError::NotifyUnavailable) where it is
/// not, and also on rings whose producer does not wake sleepers.
pub struct AsyncRingConsumer<T: Copy + 'static> {
    /// Created on the first wait, inside the runtime. Declared before `inner`, so a pending
    /// stream wait is cancelled while the ring is still mapped.
    notifier: Option<FutexNotifier>,
    /// Wait in progress across `Stream::poll_next` calls.
    stream_wait: WaitState,
    inner: RingConsumer<T>,
    spins: u32,
}

impl<T: Copy + Send + 'static> AsyncRingConsumer<T> {
    /// Attaches to a shared memory ring buffer at `path`.
    pub fn attach<P: AsRef<Path>>(path: P) -> Result<Self> {
        Self::from_consumer(RingConsumer::attach(path)?)
    }

    /// Wraps an existing `RingConsumer`, checking that wake-up notifications work for it.
    pub fn from_consumer(inner: RingConsumer<T>) -> Result<Self> {
        check_support()?;
        check_ring(inner.header_ref())?;
        Ok(Self { notifier: None, stream_wait: WaitState::default(), inner, spins: 32 })
    }

    /// Sets how many times an empty ring is re-checked with a spin hint before sleeping.
    pub fn with_spins(mut self, spins: u32) -> Self {
        self.spins = spins;
        self
    }

    /// Non-blocking try-recv returning `Some(T)` or `None`.
    #[inline(always)]
    pub fn try_recv(&mut self) -> Option<T> {
        self.inner.try_recv()
    }

    /// Non-blocking receive with explicit `RecvStatus` (Ok, Empty, or Lapped).
    #[inline(always)]
    pub fn recv_status(&mut self) -> RecvStatus<T> {
        self.inner.recv_status()
    }

    /// Waits until a message is published, without reading it.
    pub async fn wait(&mut self) -> Result<()> {
        let Self { notifier, stream_wait, inner, .. } = self;
        if notifier.is_none() {
            *notifier = Some(FutexNotifier::new()?);
        }
        let notifier = notifier.as_mut().unwrap();
        stream_wait.disarm(notifier, [inner.header_ref()]);
        notifier.wait([inner]).await
    }

    /// Spins up to `spins` times for the next publish; false if none arrived.
    #[inline]
    fn spin_for_publish(&self) -> bool {
        let header = self.inner.header_ref();
        (0..self.spins).any(|_| {
            core::hint::spin_loop();
            published(header, self.inner.cursor())
        })
    }

    /// Spins briefly, then sleeps until the next publish.
    async fn await_publish(&mut self) -> Result<()> {
        if self.spin_for_publish() {
            return Ok(());
        }
        self.wait().await
    }

    /// Receives the next message, sleeping until one is published.
    pub async fn recv(&mut self) -> Result<T> {
        self.recv_detailed().await.map(|(item, _)| item)
    }

    /// Receives the next message with the number of messages the producer overwrote before
    /// they were read (0 when none were lost).
    pub async fn recv_detailed(&mut self) -> Result<(T, u64)> {
        loop {
            match self.inner.recv_status() {
                RecvStatus::Ok(item) => return Ok((item, 0)),
                RecvStatus::Lapped { skipped, item } => return Ok((item, skipped)),
                RecvStatus::Empty => self.await_publish().await?,
            }
        }
    }

    /// Receives between one and `buf.len()` messages, sleeping until at least one is
    /// published. Lost messages show in [`lapped_count`](Self::lapped_count).
    pub async fn recv_batch(&mut self, buf: &mut [T]) -> Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            let count = self.inner.recv_batch(buf);
            if count > 0 {
                return Ok(count);
            }
            self.await_publish().await?;
        }
    }

    /// Jumps cursor directly to the latest published sequence, skipping any backlog.
    pub fn jump_to_latest(&mut self) -> u64 {
        self.inner.jump_to_latest()
    }

    /// Jumps cursor to the oldest message still surviving in the buffer.
    pub fn jump_to_oldest(&mut self) -> u64 {
        self.inner.jump_to_oldest()
    }

    /// Total count of messages skipped due to writer lapping.
    #[inline]
    pub fn lapped_count(&self) -> u64 {
        self.inner.lapped_count()
    }

    /// Current cursor sequence number.
    #[inline]
    pub fn cursor(&self) -> u64 {
        self.inner.cursor()
    }

    /// Buffer capacity.
    #[inline]
    pub fn capacity(&self) -> u64 {
        self.inner.capacity()
    }

    /// Lag behind the producer.
    #[inline]
    pub fn lag(&self) -> u64 {
        self.inner.lag()
    }
}

impl<T: Copy + 'static> Drop for AsyncRingConsumer<T> {
    fn drop(&mut self) {
        // Remove the stream's sleeper registration while `inner` keeps the ring mapped.
        if let Some(notifier) = self.notifier.as_mut() {
            self.stream_wait.disarm(notifier, [self.inner.header_ref()]);
        }
    }
}

impl<T: Copy + Send + 'static> WaitTarget for AsyncRingConsumer<T> {
    #[inline]
    fn ring_header(&self) -> &RingHeader {
        self.inner.header_ref()
    }

    #[inline]
    fn next_sequence(&self) -> u64 {
        self.inner.cursor()
    }
}

/// The stream never ends; it yields `Err` only if the kernel wait fails. While the ring is
/// empty the task sleeps until the producer publishes.
impl<T: Copy + Send + Unpin + 'static> Stream for AsyncRingConsumer<T> {
    type Item = Result<T>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Self { notifier, stream_wait, inner, .. } = self.get_mut();
        loop {
            if let Some(item) = inner.try_recv() {
                // Woken: stop counting as asleep, so publishes made while the items are
                // processed cost the producer no wake-up syscall.
                if let Some(notifier) = notifier.as_mut() {
                    stream_wait.disarm(notifier, [inner.header_ref()]);
                }
                return Poll::Ready(Some(Ok(item)));
            }
            if notifier.is_none() {
                match FutexNotifier::new() {
                    Ok(created) => *notifier = Some(created),
                    Err(e) => return Poll::Ready(Some(Err(e))),
                }
            }
            let notifier = notifier.as_mut().unwrap();
            if let Err(e) = std::task::ready!(stream_wait.poll(notifier, cx, &[&mut *inner])) {
                return Poll::Ready(Some(Err(e)));
            }
        }
    }
}
