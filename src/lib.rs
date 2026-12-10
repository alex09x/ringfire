//! Lock-free shared-memory IPC ring buffer for Linux in Rust, with TCP and UDP multicast/unicast mirroring.
//!
//! # ringfire
//!
//! Strictly Linux-only (`/dev/shm`, `sys_futex`, `sys_membarrier`) inter-process communication
//! ring buffer, variable-length blob arena, and O(1) seqlock-backed Blackboard state table,
//! designed as the cross-process counterpart to `rapidfire`.
//!
//! Operates over memory-mapped `/dev/shm` files with 128-byte cache-line aligned headers,
//! atomic release/acquire synchronization, `LatestWins` lossy overflow handling or
//! `LosslessBackpressure`, selectable wait strategies (`BusySpin`, `YieldBackoff`, `FutexWait`),
//! and cross-host ring mirroring over TCP, UDP multicast, or UDP unicast. Each publish wakes
//! every sleeping consumer; Tokio consumers sleep on io_uring futex waits (Linux 6.7+, see
//! [`notify`]) instead of polling, and one task can wait on several rings at once.
//!
//! Linux is the only supported platform. On macOS the crate still compiles, so that crates
//! depending on it can be type-checked there, but nothing Linux provides is emulated: a futex
//! sleep becomes a thread yield, a wake-up does nothing, and async waits cannot be set up:
//! `notify::check_support`, `FutexNotifier::new` and `AsyncRingConsumer::from_consumer`
//! (which `attach` calls once the ring is open) fail with [`RingfireError::NotifyUnavailable`].
//!
//! - Project overview: <https://prod.codes/projects/ringfire/>
//! - Network mirroring architecture: <https://prod.codes/blog/ringfire-the-ring-itself-on-the-other-machine/>
//! - Author: [Alexander Panasenko](https://prod.codes/about/)

pub mod arena;
pub mod blackboard;
pub mod blob;
pub mod checkpoint;
pub mod error;
pub mod ffi;
pub mod header;
pub mod mpmc;
pub mod multiplexer;
pub mod registry;
pub mod replication;
pub mod shm;
pub mod signature;
pub mod spmc;
pub mod tsc;
pub mod wait;

#[cfg(feature = "tokio")]
pub mod async_ring;
#[cfg(feature = "tokio")]
pub mod notify;

// Re-export primary types
pub use arena::{ArenaHeader, BlobRef, PayloadArena};
pub use blackboard::{BlackboardConsumer, BlackboardProducer};
pub use blob::{BlobConsumer, BlobPacket, BlobProducer, BlobProducerBuilder, BlobRecvStatus};
pub use checkpoint::OffsetCheckpoint;
pub use error::{Result, RingfireError};
pub use multiplexer::RingMultiplexer;
#[cfg(feature = "tokio")]
pub use multiplexer::AsyncRingMultiplexer;
pub use header::{
    BlackboardHeader, BlackboardSlot, ReaderSlot, RingHeader, Slot, BLACKBOARD_MAGIC,
    BLACKBOARD_VERSION, FLAG_MODE_MPMC, FLAG_MODE_SPMC, FLAG_POLICY_LATEST_WINS,
    FLAG_NOTIFIES_WAITERS, FLAG_POLICY_LOSSLESS_BACKPRESSURE, FLAG_SPARSE, FLAG_WITH_ARENA,
    FLAG_WITH_REGISTRY, RINGFIRE_MAGIC, RINGFIRE_VERSION, SLOT_WRITING,
};
pub use mpmc::{MpmcProducer, MpmcQueueConsumer};
pub use registry::{ReaderInfo, ReaderRegistration, ReaderRegistry, DEFAULT_MAX_READERS};
pub use replication::{
    Geometry, Mirror, MirrorBuilder, MirrorHandle, MirrorStart, MulticastConfig, ReplicaServer,
};
pub use signature::{compute_layout_signature, fnv1a64, LayoutSignature};
pub use spmc::{
    CleanupMode, ConsumerStartMode, FlowControl, RecvStatus, RingConsumer, RingConsumerBuilder,
    RingProducer, RingProducerBuilder,
};
pub use tsc::CycleStamp;
pub use wait::{BusySpin, FutexWait, WaitStrategy, WaitTarget, YieldBackoff};

#[cfg(feature = "tokio")]
pub use async_ring::AsyncRingConsumer;
#[cfg(feature = "tokio")]
pub use notify::FutexNotifier;

#[cfg(test)]
#[path = "../tests/unit/lib.rs"]
mod tests;
