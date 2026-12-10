/*
 * ringfire — Lock-free shared-memory IPC ring buffer for Linux
 * Copyright (c) 2026 Alexander Panasenko
 *
 * Contact: alex@prod.codes
 * Author: https://prod.codes/about/
 * Project: https://github.com/alex09x/ringfire
 * SPDX-License-Identifier: MIT OR Apache-2.0
 */

//! The notifier on targets other than Linux, which have no io_uring futex waits. It keeps
//! the API of the Linux notifier so that dependents type-check, but cannot be created:
//! every way to get one fails with [`RingfireError::NotifyUnavailable`].

use std::convert::Infallible;
use std::task::{Context, Poll};

use crate::error::{Result, RingfireError};
use crate::header::RingHeader;
use crate::wait::WaitTarget;

fn unavailable() -> RingfireError {
    RingfireError::NotifyUnavailable(format!(
        "io_uring futex waits need Linux 6.7 or newer; this build targets {}",
        std::env::consts::OS
    ))
}

/// Fails with [`RingfireError::NotifyUnavailable`]: io_uring futex waits exist only on Linux.
pub fn check_support() -> Result<()> {
    Err(unavailable())
}

/// One io_uring and eventfd that turn producer wake-ups into Tokio task wake-ups (Linux
/// only). On this target [`FutexNotifier::new`] always fails, so no value exists.
#[derive(Debug)]
pub struct FutexNotifier {
    never: Infallible,
}

impl FutexNotifier {
    /// Fails with [`RingfireError::NotifyUnavailable`]: io_uring futex waits exist only on
    /// Linux.
    pub fn new() -> Result<Self> {
        Err(unavailable())
    }

    /// Proof that this code is unreachable: a notifier cannot be created on this target.
    fn absurd(&self) -> ! {
        match self.never {}
    }
}

/// State of a wait in progress. There is none on this target, because a wait needs a
/// notifier.
#[derive(Debug, Default)]
pub(crate) struct WaitState {}

impl WaitState {
    pub(crate) fn poll(
        &mut self,
        notifier: &mut FutexNotifier,
        _cx: &mut Context<'_>,
        _targets: &[&mut dyn WaitTarget],
    ) -> Poll<Result<()>> {
        notifier.absurd()
    }

    pub(crate) fn disarm<'h>(
        &mut self,
        notifier: &mut FutexNotifier,
        _headers: impl IntoIterator<Item = &'h RingHeader>,
    ) {
        notifier.absurd()
    }
}
