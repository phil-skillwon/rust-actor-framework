//! Local [`Multicaster<P>`] fan-out primitive and zero-allocation
//! [`BroadcastReport`].
//!
//! Design invariants (SPEC §11.2 & §11.4, Q69 & Q79):
//! - Holds **strong** [`ActorRef<P>`] handles to subscribers (matching CAF's
//!   strong group keepalive so background subscribers do not unexpectedly exit
//!   with `Unreachable`).
//! - Attaches lightweight `attach_on_terminate` atomic flags on `subscribe` so
//!   terminated subscribers are lazily compacted out without requiring the
//!   host to be an Actor or implement `on_watched_down`.
//! - Zero-clone fan-out via `Payload::Shared(Arc<P>)` and zero-allocation
//!   [`BroadcastReport`].

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::actor::{Actor, ActorRef, Context};
use crate::blocking::{BlockingActor, BlockingCtx};
use crate::error::SendError;
use crate::id::ActorAddr;
use crate::mailbox::{Envelope, MessageOrigin, Priority};
use crate::protocol::{BroadcastPayload, Payload, Protocol};
use crate::runtime::control_block::AttachmentId;

/// Stack-allocated, zero-heap-allocation aggregate report returned by
/// [`Multicaster`] fan-out operations.
#[derive(Clone, Copy, PartialEq, Eq, Default, Debug)]
pub struct BroadcastReport {
    /// Number of subscribers whose mailbox / send queue accepted the message.
    pub accepted: usize,
    /// Number of subscribers skipped because their bounded mailbox or remote
    /// write queue was full.
    pub mailbox_full: usize,
    /// Number of subscribers skipped (and lazily pruned) because they had
    /// terminated or closed.
    pub closed: usize,
    /// Number of remote subscribers skipped because encoding the broadcast
    /// payload failed (e.g. `FrameTooLarge` or unexported embedded `ActorRef`).
    pub encode_failed: usize,
}

struct MemberSlot<P: Protocol> {
    addr: ActorAddr,
    actor: ActorRef<P>,
    terminated: Arc<AtomicBool>,
    attachment_id: AttachmentId,
}

/// Subscriber count threshold above which `Multicaster` lazily builds an
/// `O(1)` address-to-slot index map, avoiding `O(N^2)` subscribe/unsubscribe
/// churn while keeping small groups (`<= 16`) zero-overhead and `const fn new()`.
const INDEX_PROMOTE_THRESHOLD: usize = 16;

/// Embeddable single-protocol multicast fan-out container holding strong
/// [`ActorRef<P>`] subscriber references with automatic lazy termination cleanup
/// and zero-residue revocable termination hooks.
///
/// Can live inside any `Actor`, `BlockingActor`, or ordinary non-actor Rust
/// struct without adding an extra actor hop.
pub struct Multicaster<P: Protocol> {
    members: Vec<MemberSlot<P>>,
    index: Option<HashMap<ActorAddr, usize>>,
}

impl<P: Protocol> Multicaster<P> {
    /// Creates an empty `Multicaster<P>`.
    #[inline]
    pub const fn new() -> Self {
        Self {
            members: Vec::new(),
            index: None,
        }
    }

    #[inline]
    fn find_slot(&self, addr: ActorAddr) -> Option<usize> {
        if let Some(ref map) = self.index {
            map.get(&addr).copied()
        } else {
            self.members.iter().position(|m| m.addr == addr)
        }
    }

    /// Removes `members[pos]` via `swap_remove` and keeps `self.index` consistent in O(1).
    #[inline]
    fn swap_remove_slot(&mut self, pos: usize) -> MemberSlot<P> {
        let removed = self.members.swap_remove(pos);
        if let Some(ref mut map) = self.index {
            map.remove(&removed.addr);
            if pos < self.members.len() {
                map.insert(self.members[pos].addr, pos);
            }
        }
        removed
    }

    fn ensure_index(&mut self) {
        if self.index.is_none() && self.members.len() >= INDEX_PROMOTE_THRESHOLD {
            let mut map = HashMap::with_capacity(self.members.len() * 2);
            for (idx, slot) in self.members.iter().enumerate() {
                map.insert(slot.addr, idx);
            }
            self.index = Some(map);
        }
    }

    /// Subscribes `member` to this multicaster, returning `true` if newly added
    /// or `false` if already subscribed or already terminated.
    ///
    /// Keeps `member` strongly alive until unsubscribed, dropped, or `member`
    /// terminates via `quit`/`kill`/panic/shutdown.
    pub fn subscribe(&mut self, member: ActorRef<P>) -> bool {
        let addr = member.addr();
        if let Some(pos) = self.find_slot(addr) {
            if !self.members[pos].terminated.load(Ordering::Acquire) {
                return false;
            }
            let dead = self.swap_remove_slot(pos);
            dead.actor.detach_on_terminate(dead.attachment_id);
        }

        let flag = Arc::new(AtomicBool::new(false));
        let flag_for_cb = Arc::clone(&flag);
        let attachment_id = member.attach_on_terminate(move |_| {
            flag_for_cb.store(true, Ordering::Release);
        });
        if attachment_id.is_none() || flag.load(Ordering::Acquire) {
            return false;
        }

        let new_idx = self.members.len();
        self.members.push(MemberSlot {
            addr,
            actor: member,
            terminated: flag,
            attachment_id,
        });
        if let Some(ref mut map) = self.index {
            map.insert(addr, new_idx);
        } else if self.members.len() >= INDEX_PROMOTE_THRESHOLD {
            self.ensure_index();
        }
        true
    }

    /// Removes the subscriber with address `addr` and revokes its termination
    /// hook immediately (zero-residue cleanup), returning `true` if present
    /// and still live.
    pub fn unsubscribe(&mut self, addr: ActorAddr) -> bool {
        if let Some(pos) = self.find_slot(addr) {
            let removed = self.swap_remove_slot(pos);
            removed.actor.detach_on_terminate(removed.attachment_id);
            !removed.terminated.load(Ordering::Acquire)
        } else {
            false
        }
    }

    /// Returns the number of currently live subscribers.
    #[inline]
    pub fn len(&self) -> usize {
        self.members
            .iter()
            .filter(|m| !m.terminated.load(Ordering::Acquire))
            .count()
    }

    /// Returns `true` if there are no live subscribers (`O(1)` short-circuiting).
    #[inline]
    pub fn is_empty(&self) -> bool {
        !self
            .members
            .iter()
            .any(|m| !m.terminated.load(Ordering::Acquire))
    }

    /// Broadcasts a `#[broadcast]`-typed message outside an actor context
    /// (`sender = None`, `broadcaster = None`), wrapping it in a single `Arc<P>`
    /// for zero-clone local fan-out.
    #[inline]
    pub fn push_msg<B: BroadcastPayload<P>>(&mut self, msg: B) -> BroadcastReport {
        self.push(msg.into_shared_protocol())
    }

    /// Broadcasts a `#[broadcast]`-typed message from inside an event-based
    /// actor, setting `sender = Some(ctx.self_addr())` and
    /// `broadcaster = Some(ctx.self_addr())`.
    #[inline]
    pub fn push_msg_from<A: Actor, B: BroadcastPayload<P>>(
        &mut self,
        ctx: &Context<A>,
        msg: B,
    ) -> BroadcastReport {
        self.push_from(ctx, msg.into_shared_protocol())
    }

    /// Broadcasts a pre-wrapped `Arc<P>` outside an actor context
    /// (`sender = None`, `broadcaster = None`).
    #[inline]
    pub fn push(&mut self, msg: Arc<P>) -> BroadcastReport {
        self.push_internal(msg, None, MessageOrigin::Direct)
    }

    /// Broadcasts a pre-wrapped `Arc<P>` from inside an event-based actor,
    /// recording `sender = Some(ctx.self_addr())` and
    /// `broadcaster = Some(ctx.self_addr())`.
    #[inline]
    pub fn push_from<A: Actor>(&mut self, ctx: &Context<A>, msg: Arc<P>) -> BroadcastReport {
        let addr = ctx.self_addr();
        self.push_internal(
            msg,
            Some(addr),
            MessageOrigin::Multicast { broadcaster: addr },
        )
    }

    /// Broadcasts a pre-wrapped `Arc<P>` from inside a `BlockingActor`,
    /// recording `sender = Some(ctx.self_addr())` and
    /// `broadcaster = Some(ctx.self_addr())`.
    #[inline]
    pub fn push_from_blocking<A: BlockingActor>(
        &mut self,
        ctx: &BlockingCtx<A>,
        msg: Arc<P>,
    ) -> BroadcastReport {
        let addr = ctx.self_addr();
        self.push_internal(
            msg,
            Some(addr),
            MessageOrigin::Multicast { broadcaster: addr },
        )
    }

    /// Internal fan-out entry preserving an explicit logical `sender` and
    /// `origin` (used by `BroadcastActor` to keep the original publisher's
    /// `sender` while recording itself as `broadcaster`).
    pub(crate) fn push_internal(
        &mut self,
        msg: Arc<P>,
        sender: Option<ActorAddr>,
        origin: MessageOrigin,
    ) -> BroadcastReport {
        let mut report = BroadcastReport::default();
        if !msg.is_broadcast_variant() {
            log::error!(
                "Multicaster rejected non-#[broadcast] variant on protocol `{}` (SPEC §11.2)",
                P::WIRE_NAME
            );
            return report;
        }
        if self.members.is_empty() {
            return report;
        }

        // Single-encode remote broadcast cache: serializes `msg` at most ONCE
        // per local `ActorSystem` instance across all N remote proxy subscribers
        // (zero-allocation single-slot fast path; spills lazily to a small Vec
        // only when proxies from multiple ActorSystems appear interleaved).
        #[cfg(feature = "remote")]
        enum CachedRemoteEntry {
            Encoded {
                variant_id: crate::id::VariantId,
                body: bytes::Bytes,
            },
            CodecFailed,
        }
        #[cfg(feature = "remote")]
        enum RemoteCache {
            Empty,
            Single(usize, CachedRemoteEntry),
            Multi(Vec<(usize, CachedRemoteEntry)>),
        }
        #[cfg(feature = "remote")]
        impl RemoteCache {
            #[inline]
            fn get(&self, key: usize) -> Option<&CachedRemoteEntry> {
                match self {
                    Self::Empty => None,
                    Self::Single(k, entry) => (*k == key).then_some(entry),
                    Self::Multi(entries) => entries.iter().find(|(k, _)| *k == key).map(|(_, e)| e),
                }
            }

            fn insert(&mut self, key: usize, entry: CachedRemoteEntry) {
                match self {
                    Self::Empty => *self = Self::Single(key, entry),
                    Self::Single(_, _) => {
                        let prev = std::mem::replace(self, Self::Empty);
                        if let Self::Single(k0, e0) = prev {
                            *self = Self::Multi(vec![(k0, e0), (key, entry)]);
                        }
                    }
                    Self::Multi(entries) => entries.push((key, entry)),
                }
            }
        }
        #[cfg(feature = "remote")]
        let mut remote_cache = RemoteCache::Empty;

        let mut i = 0;
        while i < self.members.len() {
            if self.members[i].terminated.load(Ordering::Acquire) {
                report.closed += 1;
                let _ = self.swap_remove_slot(i);
                continue;
            }

            #[cfg(feature = "remote")]
            if let Some(proxy) = self.members[i].actor.remote_proxy() {
                let sys_key = proxy.local_system_key();
                if remote_cache.get(sys_key).is_none() {
                    let has_broadcaster = origin.broadcaster().is_some();
                    let has_source_node =
                        sender.is_some_and(|s| s.node_id != proxy.local_node_id());
                    match proxy.encode_broadcast_body(&msg, has_broadcaster, has_source_node) {
                        Ok((variant_id, body)) => {
                            remote_cache
                                .insert(sys_key, CachedRemoteEntry::Encoded { variant_id, body });
                        }
                        Err(crate::remote::proxy::RemoteEncodeError::Codec(_err)) => {
                            remote_cache.insert(sys_key, CachedRemoteEntry::CodecFailed);
                        }
                        Err(crate::remote::proxy::RemoteEncodeError::Send(send_err)) => {
                            match send_err {
                                SendError::MailboxFull | SendError::WriteQueueFull => {
                                    report.mailbox_full += 1;
                                    i += 1;
                                }
                                SendError::ActorStopped
                                | SendError::ProxyUnreachable
                                | SendError::ActorUnpublished
                                | SendError::NoRouteToReceivingNode
                                | SendError::SystemShutdown => {
                                    report.closed += 1;
                                    let removed = self.swap_remove_slot(i);
                                    removed.actor.detach_on_terminate(removed.attachment_id);
                                }
                            }
                            continue;
                        }
                    }
                }

                let send_res = match remote_cache
                    .get(sys_key)
                    .expect("cache entry inserted above")
                {
                    CachedRemoteEntry::Encoded { variant_id, body } => proxy
                        .send_preencoded_one_way(
                            sender,
                            origin,
                            Priority::Normal,
                            *variant_id,
                            body,
                        ),
                    CachedRemoteEntry::CodecFailed => {
                        // Codec failure (e.g. FrameTooLarge or unpublished ActorRef):
                        // do NOT evict healthy remote subscribers from the group, and
                        // report accurately under `encode_failed` rather than `mailbox_full`.
                        report.encode_failed += 1;
                        i += 1;
                        continue;
                    }
                };

                match send_res {
                    Ok(()) => {
                        report.accepted += 1;
                        i += 1;
                    }
                    Err(SendError::MailboxFull | SendError::WriteQueueFull) => {
                        report.mailbox_full += 1;
                        i += 1;
                    }
                    Err(
                        SendError::ActorStopped
                        | SendError::ProxyUnreachable
                        | SendError::ActorUnpublished
                        | SendError::NoRouteToReceivingNode
                        | SendError::SystemShutdown,
                    ) => {
                        report.closed += 1;
                        let removed = self.swap_remove_slot(i);
                        removed.actor.detach_on_terminate(removed.attachment_id);
                    }
                }
                continue;
            }

            let target_addr = self.members[i].addr;
            let env = Envelope::one_way(
                sender,
                Priority::Normal,
                origin,
                Payload::Shared(Arc::clone(&msg)),
            );

            match self.members[i].actor.push_envelope(env) {
                Ok(_) => {
                    report.accepted += 1;
                    i += 1;
                }
                Err((SendError::MailboxFull | SendError::WriteQueueFull, undelivered)) => {
                    report.mailbox_full += 1;
                    undelivered.discard_on_close(target_addr);
                    i += 1;
                }
                Err((
                    SendError::ActorStopped
                    | SendError::ProxyUnreachable
                    | SendError::ActorUnpublished
                    | SendError::NoRouteToReceivingNode
                    | SendError::SystemShutdown,
                    undelivered,
                )) => {
                    report.closed += 1;
                    undelivered.discard_on_close(target_addr);
                    let removed = self.swap_remove_slot(i);
                    removed.actor.detach_on_terminate(removed.attachment_id);
                }
            }
        }

        report
    }
}

impl<P: Protocol> Drop for Multicaster<P> {
    fn drop(&mut self) {
        for slot in self.members.drain(..) {
            slot.actor.detach_on_terminate(slot.attachment_id);
        }
    }
}

impl<P: Protocol> Default for Multicaster<P> {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl<P: Protocol> std::fmt::Debug for Multicaster<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Multicaster")
            .field("protocol", &P::WIRE_NAME)
            .field("live_members", &self.len())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::{ActorId, CodecId, NodeId, ProtocolId, ProtocolVersion};
    use crate::mailbox::WakeSlot;
    use crate::protocol::stable_protocol_id;
    use crate::request::promise::RawReplyRoute;
    use crate::runtime::control_block::HostAnchor;

    #[derive(Debug)]
    enum McProto {
        Tick,
    }

    impl Protocol for McProto {
        const WIRE_NAME: &'static str = "raf.test.multicaster.proto";
        const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
        const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
        const CODEC_ID: CodecId = CodecId::WINCODE_SERDE;
        type BlockingMessage = Self;
        fn into_blocking_message(payload: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
            match payload {
                Payload::Owned(v) => v,
                Payload::Shared(_) => Self::Tick,
            }
        }
        fn is_broadcast_variant(&self) -> bool {
            true
        }
    }

    #[test]
    fn multicaster_subscribe_unsubscribe_and_drop_leave_zero_terminate_hooks() {
        let addr = ActorAddr::new(NodeId(1), ActorId(200));
        let (strong, _anchor) =
            HostAnchor::<McProto, ()>::allocate(addr, None, WakeSlot::new_async(), ());
        let member = ActorRef::from_local(strong);
        let hdr = member.local_weak_header();

        let mut mc = Multicaster::<McProto>::new();
        for _ in 0..10_000 {
            assert!(mc.subscribe(member.clone()));
            assert_eq!(hdr.on_terminate_len(), 1);
            assert!(mc.unsubscribe(addr));
            assert_eq!(hdr.on_terminate_len(), 0);
        }

        // Dropping Multicaster with active subscribers detaches all hooks.
        assert!(mc.subscribe(member.clone()));
        assert_eq!(hdr.on_terminate_len(), 1);
        drop(mc);
        assert_eq!(hdr.on_terminate_len(), 0);
    }
}
