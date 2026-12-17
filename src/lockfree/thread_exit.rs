//! Safe OS thread-exit reclamation registry modeled on C++ `ThreadExitNotifier`
//! (`concurrentqueue.h:581-655`).
//!
//! 100% safe Rust (zero `unsafe`). Ensures that when short-lived OS threads
//! exit after implicitly pushing into a [`crate::lockfree::ShardedMpsc`] or
//! [`crate::lockfree::ShardedMpmc`], their producer sub-queues are marked
//! `inactive` and recycled by future threads instead of accumulating forever.
//!
//! # Lifetime Safety
//!
//! - Moving a queue by value never invalidates any exit hook because callbacks
//!   only touch heap-allocated sub-queue / hash-table nodes, never `&Queue`.
//! - Dropping a queue before an OS thread exits invokes [`ExitGate::mark_dropped`]
//!   under its `Mutex<bool>`, synchronizing with any in-flight thread-exit
//!   callback and preventing later exits from touching freed memory.
//! - Long-lived threads that create and drop many queues automatically prune
//!   dead [`Weak<ExitGate>`] entries in amortized `O(1)`.

use std::cell::RefCell;
use std::sync::{Arc, Mutex, Weak};

/// Per-queue lifetime gate synchronized between `Drop` and exiting OS threads.
pub(crate) struct ExitGate {
    alive: Mutex<bool>,
}

impl ExitGate {
    #[inline]
    pub(crate) fn new() -> Self {
        Self {
            alive: Mutex::new(true),
        }
    }

    /// Permanently closes this gate during queue `Drop`, waiting for any
    /// currently executing thread-exit callback to finish before freeing nodes.
    #[inline]
    pub(crate) fn mark_dropped(&self) {
        let mut alive = self.alive.lock().unwrap_or_else(|p| p.into_inner());
        *alive = false;
    }
}

struct ExitHookEntry {
    gate: Weak<ExitGate>,
    callback: Box<dyn FnOnce()>,
}

struct ThreadExitList {
    entries: Vec<ExitHookEntry>,
}

impl Drop for ThreadExitList {
    fn drop(&mut self) {
        for entry in self.entries.drain(..) {
            if let Some(gate) = entry.gate.upgrade() {
                let alive = gate.alive.lock().unwrap_or_else(|p| p.into_inner());
                if *alive {
                    (entry.callback)();
                }
            }
        }
    }
}

thread_local! {
    static EXIT_LIST: RefCell<ThreadExitList> = const {
        RefCell::new(ThreadExitList {
            entries: Vec::new(),
        })
    };
}

/// Registers a one-shot callback to run when the calling OS thread exits,
/// guarded by `gate` so the callback is skipped if the owning queue drops first.
///
/// Returns `true` if registered, or `false` if the calling thread is already
/// executing TLS teardown (in which case the caller avoids panicking).
pub(crate) fn register_thread_exit_hook(
    gate: &Arc<ExitGate>,
    callback: impl FnOnce() + 'static,
) -> bool {
    let weak = Arc::downgrade(gate);
    let boxed: Box<dyn FnOnce()> = Box::new(callback);
    EXIT_LIST
        .try_with(|cell| {
            let mut list = cell.borrow_mut();
            if list.entries.len() == list.entries.capacity() && !list.entries.is_empty() {
                list.entries.retain(|e| e.gate.strong_count() > 0);
            }
            list.entries.push(ExitHookEntry {
                gate: weak,
                callback: boxed,
            });
        })
        .is_ok()
}
