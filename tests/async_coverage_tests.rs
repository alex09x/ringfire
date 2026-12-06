/*
 * ringfire — Lock-free shared-memory IPC ring buffer for Linux
 * Copyright (c) 2026 Alexander Panasenko
 *
 * Contact: alex@prod.codes
 * Author: https://prod.codes/about/
 * Project: https://github.com/alex09x/ringfire
 * SPDX-License-Identifier: MIT OR Apache-2.0
 */

#![cfg(feature = "tokio")]
use futures_core::Stream;
use ringfire::notify::{MAX_WAIT_TARGETS, check_support};
use ringfire::*;
use std::future::{Future, poll_fn};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

struct Dir(PathBuf);
impl Dir {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "ringfire-async-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Consumers currently counted as asleep on the ring.
fn sleepers(target: &impl WaitTarget) -> u32 {
    target
        .ring_header()
        .waiting_consumers
        .load(Ordering::SeqCst)
}

const LIMIT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn async_receive_sleeps_until_publish_and_preserves_values() {
    let d = Dir::new();
    let path = d.path("ring");
    let mut p = RingProducer::<u64>::create(&path, 4).unwrap();
    let observer = RingConsumer::<u64>::attach(&path).unwrap();
    let mut c = AsyncRingConsumer::<u64>::attach(&path)
        .unwrap()
        .with_spins(2);
    assert_eq!(
        (c.capacity(), c.cursor(), c.lag(), c.lapped_count()),
        (4, 1, 0, 0)
    );
    assert!(matches!(c.recv_status(), RecvStatus::Empty));
    let mut cx = Context::from_waker(Waker::noop());

    let mut recv = Box::pin(c.recv());
    assert!(recv.as_mut().poll(&mut cx).is_pending());
    assert_eq!(
        sleepers(&observer),
        1,
        "the pending receive sleeps on the ring"
    );
    p.push(&41);
    assert_eq!(
        tokio::time::timeout(LIMIT, recv).await.unwrap().unwrap(),
        41
    );
    assert_eq!(sleepers(&observer), 0);

    let mut recv = Box::pin(c.recv_detailed());
    assert!(recv.as_mut().poll(&mut cx).is_pending());
    p.push(&42);
    assert_eq!(
        tokio::time::timeout(LIMIT, recv).await.unwrap().unwrap(),
        (42, 0)
    );

    let mut buf = [0; 4];
    let mut recv = Box::pin(c.recv_batch(&mut buf));
    assert!(recv.as_mut().poll(&mut cx).is_pending());
    p.push_batch(&[43, 44]);
    assert_eq!(tokio::time::timeout(LIMIT, recv).await.unwrap().unwrap(), 2);
    assert_eq!(&buf[..2], &[43, 44]);
    assert_eq!(c.recv_batch(&mut []).await.unwrap(), 0);

    p.push_batch(&[45, 46, 47, 48, 49, 50]);
    assert_eq!(c.recv_detailed().await.unwrap(), (47, 2));
    assert_eq!(c.lapped_count(), 2);
    assert_eq!(c.jump_to_latest(), 2);
    assert_eq!(c.try_recv(), Some(50));
    p.push_batch(&[51, 52, 53, 54, 55, 56]);
    assert_eq!(c.jump_to_oldest(), 2);
    assert_eq!(c.cursor(), 13);
    assert_eq!(c.lag(), 4);
    assert_eq!(c.recv().await.unwrap(), 53);
    assert_eq!(c.lapped_count(), 6);
    assert_eq!((c.next_sequence(), c.ring_header().capacity), (14, 4));

    // A batch receive woken by a publish reads everything published.
    let mut c = AsyncRingConsumer::<u64>::attach(&path).unwrap();
    while c.try_recv().is_some() {}
    let mut buf = [0; 4];
    let mut recv = Box::pin(c.recv_batch(&mut buf));
    assert!(recv.as_mut().poll(&mut cx).is_pending());
    p.push_batch(&[57, 58]);
    assert_eq!(tokio::time::timeout(LIMIT, recv).await.unwrap().unwrap(), 2);
    assert_eq!(&buf[..2], &[57, 58]);
    assert!(AsyncRingConsumer::<u64>::attach(d.path("missing")).is_err());
}

#[tokio::test]
async fn spinning_catches_a_publish_without_sleeping() {
    let d = Dir::new();
    let path = d.path("ring");
    let mut p = RingProducer::<u64>::create(&path, 8).unwrap();
    let mut c = AsyncRingConsumer::<u64>::attach(&path)
        .unwrap()
        .with_spins(u32::MAX);
    let writer = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(2));
        p.push(&3);
    });
    assert_eq!(c.recv().await.unwrap(), 3);
    writer.join().unwrap();
    assert_eq!(sleepers(&c), 0);
}

#[tokio::test]
async fn dropped_waits_release_their_registration_and_lose_nothing() {
    let d = Dir::new();
    let path = d.path("ring");
    let mut p = RingProducer::<u64>::create(&path, 64).unwrap();
    let observer = RingConsumer::<u64>::attach(&path).unwrap();
    let mut c = AsyncRingConsumer::<u64>::attach(&path)
        .unwrap()
        .with_spins(0);
    let mut cx = Context::from_waker(Waker::noop());
    for value in 1..=20u64 {
        let mut recv = Box::pin(c.recv());
        assert!(recv.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sleepers(&observer), 1);
        drop(recv);
        assert_eq!(
            sleepers(&observer),
            0,
            "a dropped receive left its registration"
        );
        // Published while nobody waits: the next receive still returns it.
        p.push(&value);
        assert_eq!(
            tokio::time::timeout(LIMIT, c.recv())
                .await
                .unwrap()
                .unwrap(),
            value
        );
    }

    // A stream wait in progress is cancelled when a direct wait takes over...
    assert!(Pin::new(&mut c).poll_next(&mut cx).is_pending());
    assert_eq!(sleepers(&observer), 1);
    let mut wait = Box::pin(c.wait());
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    assert_eq!(
        sleepers(&observer),
        1,
        "the stream's registration was replaced"
    );
    p.push(&21);
    tokio::time::timeout(LIMIT, wait).await.unwrap().unwrap();
    assert_eq!(c.try_recv(), Some(21));
    // ...and when the consumer is dropped.
    assert!(Pin::new(&mut c).poll_next(&mut cx).is_pending());
    assert_eq!(sleepers(&observer), 1);
    drop(c);
    assert_eq!(
        sleepers(&observer),
        0,
        "a dropped stream left its registration"
    );
}

#[tokio::test]
async fn stream_sleeps_until_publish_and_returns_to_fast_path() {
    let d = Dir::new();
    let path = d.path("ring");
    let mut p = RingProducer::<u64>::create(&path, 4).unwrap();
    let mut c = AsyncRingConsumer::<u64>::attach(&path)
        .unwrap()
        .with_spins(1);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(Pin::new(&mut c).poll_next(&mut cx).is_pending());
    assert!(Pin::new(&mut c).poll_next(&mut cx).is_pending());
    assert_eq!(sleepers(&c), 1);
    let writer = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(5));
        p.push(&7);
        p
    });
    let value = tokio::time::timeout(LIMIT, poll_fn(|cx| Pin::new(&mut c).poll_next(cx)))
        .await
        .unwrap();
    assert!(matches!(value, Some(Ok(7))));
    // Woken and reading: no longer counted as asleep.
    assert_eq!(sleepers(&c), 0);
    let mut p = writer.join().unwrap();
    p.push(&8);
    assert!(matches!(
        Pin::new(&mut c).poll_next(&mut cx),
        Poll::Ready(Some(Ok(8)))
    ));
}

#[tokio::test]
async fn async_multiplexer_sleeps_on_every_channel_and_round_robins() {
    let d = Dir::new();
    let a = d.path("a");
    let b = d.path("b");
    let mut pa = RingProducer::<u64>::create(&a, 8).unwrap();
    let mut pb = RingProducer::<u64>::create(&b, 8).unwrap();
    let mut mux = AsyncRingMultiplexer::<u64>::default();
    assert!(mux.is_empty());
    assert_eq!(mux.try_recv_any(), None);
    assert!(matches!(
        mux.recv_any().await,
        Err(RingfireError::Unsupported(_))
    ));
    assert_eq!(mux.attach(&a).unwrap(), 0);
    assert_eq!(mux.attach_named("b", &b).unwrap(), 1);
    assert_eq!(mux.len(), 2);
    assert!(!mux.is_empty());
    assert_eq!(mux.channel_name(0), Some("channel_0"));
    assert_eq!(mux.channel_name(1), Some("b"));
    assert_eq!(mux.channel_name(2), None);
    assert!(mux.attach(d.path("missing")).is_err());
    assert!(mux.attach_named("bad", d.path("missing")).is_err());
    let observer = RingConsumer::<u64>::attach(&b).unwrap();
    let mut future = Box::pin(mux.recv_any());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(future.as_mut().poll(&mut cx).is_pending());
    assert_eq!(sleepers(&observer), 1);
    pb.push(&20);
    assert_eq!(
        tokio::time::timeout(LIMIT, future).await.unwrap().unwrap(),
        (1, 20)
    );
    assert_eq!(sleepers(&observer), 0);
    pa.push_batch(&[10, 11]);
    pb.push(&21);
    assert_eq!(mux.recv_any().await.unwrap(), (0, 10));
    assert_eq!(mux.try_recv_any(), Some((1, 21)));
    assert_eq!(mux.try_recv_any(), Some((0, 11)));
    assert_eq!(mux.try_recv_any(), None);
}

#[tokio::test]
async fn notifier_rejects_waits_it_cannot_serve() {
    check_support().unwrap();
    let d = Dir::new();
    let path = d.path("ring");
    let _p = RingProducer::<u64>::create(&path, 8).unwrap();
    let mut notifier = FutexNotifier::new().unwrap();
    assert!(format!("{notifier:?}").starts_with("FutexNotifier"));
    assert!(matches!(
        notifier.wait_vec(Vec::new()).await,
        Err(RingfireError::Unsupported(_))
    ));
    let mut many: Vec<RingConsumer<u64>> = (0..=MAX_WAIT_TARGETS)
        .map(|_| RingConsumer::attach(&path).unwrap())
        .collect();
    let targets = many.iter_mut().map(|c| c as &mut dyn WaitTarget).collect();
    assert!(matches!(
        notifier.wait_vec(targets).await,
        Err(RingfireError::Unsupported(_))
    ));
}

#[test]
fn notifier_needs_a_tokio_runtime() {
    let err = FutexNotifier::new().unwrap_err();
    assert!(matches!(err, RingfireError::NotifyUnavailable(_)));
    assert!(err.to_string().contains("Tokio runtime"), "{err}");
}

/// A ring whose producer never wakes sleepers (the Python producer, releases before 0.6) is
/// refused by async consumers, and blocking receives on it sleep in bounded slices.
/// Makes the ring look as if its producer never wakes sleepers (the Python producer).
fn clear_notify_flag(path: &std::path::Path, attached: &impl WaitTarget) {
    let flags = attached.ring_header().flags;
    assert_ne!(flags & FLAG_NOTIFIES_WAITERS, 0);
    let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    let flags_offset = std::mem::offset_of!(RingHeader, flags) as u64;
    file.write_all_at(
        &(flags & !FLAG_NOTIFIES_WAITERS).to_ne_bytes(),
        flags_offset,
    )
    .unwrap();
}

#[test]
fn stream_outside_a_runtime_reads_published_records_then_reports_the_error() {
    let d = Dir::new();
    let path = d.path("ring");
    let mut p = RingProducer::<u64>::create(&path, 4).unwrap();
    let mut c = AsyncRingConsumer::<u64>::attach(&path).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    // A published record needs no notifier, so no runtime either.
    p.push(&3);
    assert!(matches!(
        Pin::new(&mut c).poll_next(&mut cx),
        Poll::Ready(Some(Ok(3)))
    ));
    // Sleeping does.
    assert!(matches!(
        Pin::new(&mut c).poll_next(&mut cx),
        Poll::Ready(Some(Err(RingfireError::NotifyUnavailable(_))))
    ));
}

#[tokio::test]
async fn stream_reports_a_ring_that_stopped_waking_sleepers() {
    let d = Dir::new();
    let path = d.path("ring");
    let _p = RingProducer::<u64>::create(&path, 4).unwrap();
    let mut c = AsyncRingConsumer::<u64>::attach(&path).unwrap();
    clear_notify_flag(&path, &c);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(
        Pin::new(&mut c).poll_next(&mut cx),
        Poll::Ready(Some(Err(RingfireError::NotifyUnavailable(_))))
    ));
    assert_eq!(sleepers(&c), 0);
}

#[tokio::test]
async fn rings_without_wake_ups_are_refused_or_bounded() {
    let d = Dir::new();
    let path = d.path("ring");
    let mut p = RingProducer::<u64>::create(&path, 8).unwrap();
    let mut c = RingConsumer::<u64>::attach(&path).unwrap();
    clear_notify_flag(&path, &c);

    let err = AsyncRingConsumer::<u64>::attach(&path).err().unwrap();
    assert!(err.to_string().contains("FLAG_NOTIFIES_WAITERS"), "{err}");
    let mut notifier = FutexNotifier::new().unwrap();
    assert!(matches!(
        notifier.wait([&mut c]).await,
        Err(RingfireError::NotifyUnavailable(_))
    ));

    let start = Instant::now();
    assert!(matches!(
        c.recv_timeout(Duration::from_millis(40)),
        RecvStatus::Empty
    ));
    assert!(start.elapsed() >= Duration::from_millis(40));
    p.push(&9);
    assert!(matches!(
        c.recv_timeout(Duration::from_secs(5)),
        RecvStatus::Ok(9)
    ));
}

#[test]
fn recv_timeout_wakes_on_publish_and_reports_lapping() {
    let d = Dir::new();
    let path = d.path("ring");
    let mut p = RingProducer::<u64>::create(&path, 4).unwrap();
    let mut c = RingConsumer::<u64>::attach(&path).unwrap();
    assert!(matches!(c.recv_timeout(Duration::ZERO), RecvStatus::Empty));
    let start = Instant::now();
    assert!(matches!(
        c.recv_timeout(Duration::from_millis(30)),
        RecvStatus::Empty
    ));
    assert!(start.elapsed() >= Duration::from_millis(30));

    let writer = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(50));
        p.push(&1);
        p
    });
    let start = Instant::now();
    assert!(matches!(
        c.recv_timeout(Duration::from_secs(30)),
        RecvStatus::Ok(1)
    ));
    assert!(
        start.elapsed() < Duration::from_secs(10),
        "woke by timeout, not by the publish"
    );
    let mut p = writer.join().unwrap();
    p.push_batch(&[2, 3, 4, 5, 6, 7]);
    assert!(matches!(
        c.recv_timeout(Duration::from_secs(1)),
        RecvStatus::Lapped {
            skipped: 2,
            item: 4
        }
    ));
}
