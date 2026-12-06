/*
 * ringfire — Lock-free shared-memory IPC ring buffer for Linux
 * Copyright (c) 2026 Alexander Panasenko
 *
 * Contact: alex@prod.codes
 * Author: https://prod.codes/about/
 * Project: https://github.com/alex09x/ringfire
 * SPDX-License-Identifier: MIT OR Apache-2.0
 */

use super::*;

#[test]
fn missing_operations_name_the_kernel_requirement() {
    let err = require_ops(&|_| false).unwrap_err();
    assert!(
        err.contains("IORING_OP_FUTEX_WAITV") && err.contains("Linux 6.7"),
        "{err}"
    );
    assert!(require_ops(&|_| true).is_ok());
}

#[test]
fn only_unexpected_completion_codes_are_errors() {
    for res in [0, 1, -libc::EAGAIN, -libc::ECANCELED, -libc::EINTR] {
        assert!(completion_result(res).is_ok(), "{res}");
    }
    assert!(completion_result(-libc::EINVAL).is_err());
}

#[test]
fn a_full_submission_queue_fails_the_wait_and_skips_the_cancel() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .unwrap();
    let _runtime = rt.enter();
    let mut notifier = FutexNotifier::new().unwrap();
    // Entries left behind by a submit that failed.
    let nop = opcode::Nop::new().build();
    while unsafe { notifier.ring.submission().push(&nop) }.is_ok() {}
    let err = notifier.submit_wait().unwrap_err();
    assert!(
        matches!(&err, RingfireError::Io(e) if e.to_string().contains("submission queue full")),
        "{err:?}"
    );
    // No room for the cancel request either: it is dropped, nothing blocks.
    notifier.cancel(1);
    assert!(notifier.ring.submission().is_full());
}
