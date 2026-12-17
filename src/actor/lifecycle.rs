//! Safe lifecycle relation helpers for ordered `Monitor` and symmetric
//! address-ordered dual-lock `Link` (zero `unsafe`).

use std::sync::atomic::{AtomicU64, Ordering};

use crate::actor::ActorRef;
use crate::id::{MonitorId, NodeMonitorId};
use crate::mailbox::Priority;
use crate::protocol::Protocol;
use crate::runtime::control_block::LocalWeakHeader;

static NEXT_MONITOR_ID: AtomicU64 = AtomicU64::new(1);
static NEXT_NODE_MONITOR_ID: AtomicU64 = AtomicU64::new(1);

/// Allocates a globally unique [`MonitorId`].
#[inline]
pub(crate) fn allocate_monitor_id() -> MonitorId {
    MonitorId::new(NEXT_MONITOR_ID.fetch_add(1, Ordering::Relaxed))
}

/// Allocates a globally unique [`NodeMonitorId`].
#[inline]
pub(crate) fn allocate_node_monitor_id() -> NodeMonitorId {
    NodeMonitorId::new(NEXT_NODE_MONITOR_ID.fetch_add(1, Ordering::Relaxed))
}

/// Registers an actor-to-actor `monitor` subscription (`Priority::Normal` for
/// default termination-barrier ordering; `Priority::High` for `monitor_urgent`),
/// supporting both local actors and remote proxies.
pub(crate) fn monitor_local_actor<P: Protocol>(
    watcher: &LocalWeakHeader,
    target: &ActorRef<P>,
    priority: Priority,
) -> MonitorId {
    let id = allocate_monitor_id();
    target.install_monitor_from_actor(watcher, id, priority);
    id
}

/// Cancels a single `MonitorId` subscription owned by `watcher`.
#[inline]
pub(crate) fn demonitor_local_actor(watcher: &LocalWeakHeader, monitor_id: MonitorId) {
    watcher.demonitor_from_watcher(monitor_id);
}

/// Establishes a symmetric, idempotent bidirectional `link` between `local` and `target`
/// (supporting both local actors and remote exported proxies via `LinkSessionTable`).
#[inline]
pub(crate) fn link_local_actors<P: Protocol>(local: &LocalWeakHeader, target: &ActorRef<P>) {
    if let Some(target_header) = target.try_local_weak_header() {
        LocalWeakHeader::link_pair(local, &target_header);
    } else {
        #[cfg(feature = "remote")]
        if let Some(pcb) = target.try_remote_pcb() {
            pcb.system()
                .remote_manager()
                .link_sessions()
                .establish_outbound(local, &pcb);
        }
    }
}

/// Symmetrically removes any active `link` between `local` and `target` without
/// affecting any `monitor` subscriptions.
#[inline]
pub(crate) fn unlink_local_actors<P: Protocol>(local: &LocalWeakHeader, target: &ActorRef<P>) {
    if let Some(target_header) = target.try_local_weak_header() {
        LocalWeakHeader::unlink_pair(local, &target_header);
    } else {
        #[cfg(feature = "remote")]
        if let Some(pcb) = target.try_remote_pcb() {
            pcb.system()
                .remote_manager()
                .link_sessions()
                .remove_outbound(local, &pcb);
        }
    }
}
