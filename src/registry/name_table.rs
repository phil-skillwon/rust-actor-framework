//! Strong-referenced single-namespace local name table (`NameTable`).
//!
//! Implements SPEC §10.1 (Q64 & Q78):
//! - Single namespace per node: `name -> (strong ActorRef<P>, exported flag)`.
//! - `register(name, actor)` creates a local private entry (`exported = false`).
//! - `publish_named` (S22) inserts an exported entry (`exported = true`) in the
//!   same namespace.
//! - Name conflict rule: if `name` is occupied by a *different* actor, returns
//!   `Err(ErrorCode::AlreadyRegistered)`.
//! - Aliases allowed: the same actor may hold multiple names; when the actor
//!   terminates, ALL aliases are removed automatically via `attach_on_terminate`.
//! - Isolation guard (Q78): `unregister(name)` ONLY removes `exported == false`
//!   entries and rejects `exported == true` entries with an error directing the
//!   caller to `unpublish_named`.

use std::any::Any;
use std::collections::HashMap;
use std::sync::{Arc, RwLock, Weak};

use crate::actor::ActorRef;
use crate::actor::handle::TerminateAttachment;
use crate::error::{ActorError, ErrorCode};
use crate::id::{ActorAddr, ProtocolId};
use crate::protocol::Protocol;

struct NameEntry {
    addr: ActorAddr,
    protocol_id: ProtocolId,
    /// Type-erased strong `ActorRef<P>` keeping the registered actor alive.
    strong_ref: Box<dyn Any + Send + Sync>,
    /// `false` for local `register`, `true` for remote `publish_named`.
    exported: bool,
}

struct HookSlot {
    gen_id: u64,
    attachment: Option<TerminateAttachment>,
}

/// Inline single-alias storage eliminating heap `Vec` allocation for the
/// dominant 1-name-per-actor case (`REG-P2`).
enum AliasList {
    One(Arc<str>),
    Many(Vec<Arc<str>>),
}

impl AliasList {
    #[inline]
    fn push(&mut self, name: Arc<str>) {
        match self {
            Self::One(_) => {
                let prev = std::mem::replace(self, Self::Many(Vec::with_capacity(2)));
                if let Self::One(first) = prev
                    && let Self::Many(v) = self
                {
                    v.push(first);
                    v.push(name);
                }
            }
            Self::Many(v) => v.push(name),
        }
    }

    /// Removes `name`, returning `true` if this list is now empty.
    #[inline]
    fn remove_and_check_empty(&mut self, name: &str) -> bool {
        match self {
            Self::One(only) => only.as_ref() == name,
            Self::Many(v) => {
                if let Some(pos) = v.iter().position(|n| n.as_ref() == name) {
                    v.swap_remove(pos);
                }
                if v.is_empty() {
                    true
                } else {
                    if v.len() == 1 {
                        let last = v.pop().expect("len == 1");
                        *self = Self::One(last);
                    }
                    false
                }
            }
        }
    }
}

struct NameTableState {
    closed: bool,
    entries: HashMap<Arc<str>, NameEntry>,
    /// Reverse index mapping each registered actor address to all its aliases
    /// for O(k) cleanup on termination (sharing a single `Arc<str>` with `entries`
    /// and avoiding heap `Vec` allocation for single-alias actors, `REG-P2`).
    by_addr: HashMap<ActorAddr, AliasList>,
    /// Active revocable `on_terminate` attachment per registered actor address;
    /// detached immediately when the actor's last alias is unregistered.
    hooks: HashMap<ActorAddr, HookSlot>,
    next_hook_gen: u64,
    /// High-water mark since last shrink so capacity reclamation is not
    /// fooled by hashbrown tombstones lowering `HashMap::capacity()` (`REG-P2`).
    peak_len: usize,
}

impl NameTableState {
    /// Reclaims excess HashMap capacity after large transient registration
    /// spikes while keeping moderate cyclic workloads free of shrink/grow
    /// rehash thrashing (`REG-P2`).
    #[inline]
    fn maybe_shrink(&mut self) {
        if self.entries.is_empty() {
            if self.peak_len > 2048 {
                self.entries.shrink_to_fit();
                self.by_addr.shrink_to_fit();
                self.hooks.shrink_to_fit();
                self.peak_len = 0;
            }
            return;
        }
        if self.peak_len >= 4096 && self.entries.len().saturating_mul(8) <= self.peak_len {
            let target = self.entries.len().saturating_mul(2).max(256);
            self.entries.shrink_to(target);
            self.by_addr
                .shrink_to(self.by_addr.len().saturating_mul(2).max(256));
            self.hooks
                .shrink_to(self.hooks.len().saturating_mul(2).max(256));
            self.peak_len = target;
        }
    }
}

/// Deferred `NameTable` drop/detach payload so callers holding an outer lock
/// (such as `ExportTable::state`) always detach termination hooks and drop
/// strong `ActorRef<P>` handles strictly OUTSIDE every lock (`R5`).
#[must_use]
pub(crate) struct NameTableCleanup {
    dropped: Option<Box<dyn Any + Send + Sync>>,
    detached: Option<TerminateAttachment>,
}

impl NameTableCleanup {
    #[inline]
    pub(crate) fn run(self) {
        if let Some(att) = self.detached {
            att.detach();
        }
        drop(self.dropped);
    }
}

/// Deferred termination-hook installation token returned by
/// [`NameTable::insert_entry_deferred`] so `ExportTable::publish_named` can
/// release `ExportTable::state` BEFORE calling `attach_on_terminate_handle` (`R5`).
#[must_use]
pub(crate) struct PendingNameHook {
    hook_gen: Option<u64>,
    /// Present only when `insert_entry_deferred` inserted a brand-new entry
    /// (`None` for idempotent re-register / local-to-exported upgrade, `REG-B3`, `REG-P2`).
    inserted_name: Option<Arc<str>>,
}

impl PendingNameHook {
    /// Finalizes local `NameTable::register` / `insert_entry`, rolling back
    /// ONLY a newly-inserted entry if `actor` closed concurrently while
    /// preserving any live termination hook needed by surviving aliases (`REG-B1`, `REG-B3`).
    pub(crate) fn finish<P: Protocol>(
        self,
        table: &NameTable,
        actor: &ActorRef<P>,
    ) -> Result<(), ActorError> {
        self.finish_inner(table, actor, true)
    }

    /// Finalizes `ExportTable::publish_named`, leaving entry removal to
    /// `ExportTable::rollback_failed_publish` under canonical
    /// `ExportTable::state -> NameTable::state` lock order to prevent temporary
    /// split-brain while still preserving/installing hooks cleanly (`REG-B1`, `REG-B3`).
    #[cfg_attr(not(feature = "remote"), allow(dead_code))]
    pub(crate) fn finish_for_export<P: Protocol>(
        self,
        table: &NameTable,
        actor: &ActorRef<P>,
    ) -> Result<(), ActorError> {
        self.finish_inner(table, actor, false)
    }

    fn finish_inner<P: Protocol>(
        self,
        table: &NameTable,
        actor: &ActorRef<P>,
        rollback_entry_on_fail: bool,
    ) -> Result<(), ActorError> {
        let addr = actor.addr();
        let make_err = || {
            let msg = match self.inserted_name.as_deref() {
                Some(name) => format!("actor {addr} terminated while registering name `{name}`"),
                None => format!("actor {addr} terminated while registering name"),
            };
            ActorError::with_message(ErrorCode::UnknownActor, msg)
        };
        let Some(expected_gen) = self.hook_gen else {
            // Even when an earlier alias already installed the termination hook,
            // verify the actor did not enter `on_exit` (`CLOSED_BIT`) or terminate
            // concurrently (`REG-B2`, `REG-B3`). Only remove entries newly inserted
            // by THIS call when `rollback_entry_on_fail` is true.
            if actor.is_closed() || actor.is_terminated() {
                if rollback_entry_on_fail
                    && let Some(ref name) = self.inserted_name
                    && let Some(cleanup) = table.remove_if_addr_deferred(name, addr)
                {
                    cleanup.run();
                }
                return Err(make_err());
            }
            return Ok(());
        };

        let weak_state: Weak<RwLock<NameTableState>> = Arc::downgrade(&table.state);
        let att = actor.attach_on_terminate_handle(move |_| {
            if let Some(state_arc) = weak_state.upgrade() {
                let dropped = remove_all_for_addr(&state_arc, addr);
                // Drop strong ActorRefs strictly outside the lock!
                drop(dropped);
            }
        });

        // If `att.is_none()`, `attach_on_terminate_handle` fired synchronously
        // (`remove_all_for_addr` already ran). If `actor.is_closed() || actor.is_terminated()`,
        // the actor entered `on_exit` or terminated concurrently.
        //
        // CRITICAL (`REG-B1`): NEVER unconditionally detach a live `att` when
        // another alias (registered concurrently with `hook_gen == None`) or a
        // pending `ExportTable::rollback_failed_publish` still resides in `by_addr`;
        // install `att` onto `hooks[addr]` if `by_addr[addr]` remains non-empty so
        // `notify_terminated()` or subsequent `unregister`/`rollback` cleans up
        // with zero leaked entries and zero leaked hooks!
        if att.is_none() || actor.is_closed() || actor.is_terminated() {
            let (cleanup, orphan_att) = {
                let mut state = table.state.write().unwrap_or_else(|p| p.into_inner());
                let cleanup = if rollback_entry_on_fail
                    && let Some(ref name) = self.inserted_name
                    && state
                        .entries
                        .get(name.as_ref())
                        .is_some_and(|e| e.addr == addr)
                {
                    let removed = state
                        .entries
                        .remove(name.as_ref())
                        .expect("entry verified present");
                    let det = remove_alias_from_index(&mut state, removed.addr, name.as_ref());
                    state.maybe_shrink();
                    Some(NameTableCleanup {
                        dropped: Some(removed.strong_ref),
                        detached: det,
                    })
                } else {
                    None
                };
                let orphan_att = if att.is_none() {
                    None
                } else if !state.closed
                    && state.by_addr.contains_key(&addr)
                    && let Some(slot) = state.hooks.get_mut(&addr)
                    && slot.gen_id == expected_gen
                {
                    slot.attachment = Some(att);
                    None
                } else {
                    Some(att)
                };
                (cleanup, orphan_att)
            };
            if let Some(c) = cleanup {
                c.run();
            }
            if let Some(orphan) = orphan_att {
                orphan.detach();
            }
            return Err(make_err());
        }

        let orphan_att = {
            let mut state = table.state.write().unwrap_or_else(|p| p.into_inner());
            if !state.closed
                && state.by_addr.contains_key(&addr)
                && let Some(slot) = state.hooks.get_mut(&addr)
                && slot.gen_id == expected_gen
            {
                slot.attachment = Some(att);
                None
            } else {
                Some(att)
            }
        };
        if let Some(orphan) = orphan_att {
            orphan.detach();
        }
        Ok(())
    }
}

/// Strong-referenced single-namespace name registry shared across an [`crate::ActorSystem`].
pub(crate) struct NameTable {
    state: Arc<RwLock<NameTableState>>,
}

impl NameTable {
    pub(crate) fn new() -> Self {
        Self {
            state: Arc::new(RwLock::new(NameTableState {
                closed: false,
                entries: HashMap::new(),
                by_addr: HashMap::new(),
                hooks: HashMap::new(),
                next_hook_gen: 0,
                peak_len: 0,
            })),
        }
    }

    /// Registers a local private name (`exported = false`) for `actor`.
    pub(crate) fn register<P: Protocol>(
        &self,
        name: String,
        actor: ActorRef<P>,
    ) -> Result<(), ActorError> {
        self.insert_entry(name, actor, false)
    }

    /// Inserts a name entry (either local `exported = false` or remote `exported = true`).
    ///
    /// Shared by `register` (S17) and `publish_named` (S22) to guarantee strict
    /// single-namespace conflict checking.
    pub(crate) fn insert_entry<P: Protocol>(
        &self,
        name: String,
        actor: ActorRef<P>,
        exported: bool,
    ) -> Result<(), ActorError> {
        let pending = self.insert_entry_deferred(name, actor.clone(), exported)?;
        pending.finish(self, &actor)
    }

    /// Inserts the entry under `self.state` without calling
    /// `attach_on_terminate_handle` or acquiring remote proxy locks (`REG-B2`),
    /// returning a [`PendingNameHook`] that the caller MUST finalize via
    /// [`PendingNameHook::finish`] or [`PendingNameHook::finish_for_export`]
    /// strictly outside any outer lock (`ExportTable::state`, `R5`).
    pub(crate) fn insert_entry_deferred<P: Protocol>(
        &self,
        name: String,
        actor: ActorRef<P>,
        exported: bool,
    ) -> Result<PendingNameHook, ActorError> {
        let addr = actor.addr();
        let mut state = self.state.write().unwrap_or_else(|p| p.into_inner());
        if state.closed {
            return Err(ActorError::new(ErrorCode::ActorSystemShutdown));
        }
        // Lock-free liveness check avoids both 4 atomic RMWs on local actors
        // and nested `pcb.state -> proxies -> peers` locking on remote proxies (`REG-B2`, `REG-P2`).
        if actor.is_closed() || actor.is_terminated() {
            return Err(ActorError::with_message(
                ErrorCode::UnknownActor,
                format!("cannot register name `{name}` for already-terminated actor {addr}"),
            ));
        }
        if let Some(existing) = state.entries.get(name.as_str()) {
            if existing.addr != addr {
                return Err(ActorError::with_message(
                    ErrorCode::AlreadyRegistered,
                    format!(
                        "name `{name}` is already registered to actor {}",
                        existing.addr
                    ),
                ));
            }
            // Same actor re-registering the same name:
            // - Local register on an already-exported name keeps `exported = true` (no downgrade).
            // - Remote publish_named on an existing local name upgrades to `exported = true`
            //   or reports AlreadyPublished if already exported.
            if exported && existing.exported {
                return Err(ActorError::with_message(
                    ErrorCode::AlreadyPublished,
                    format!("name `{name}` is already published"),
                ));
            }
            if exported && let Some(entry) = state.entries.get_mut(name.as_str()) {
                entry.exported = true;
            }
            return Ok(PendingNameHook {
                hook_gen: None,
                inserted_name: None,
            });
        }

        let key: Arc<str> = Arc::from(name);
        let install_gen = if !state.hooks.contains_key(&addr) {
            state.next_hook_gen = state.next_hook_gen.wrapping_add(1).max(1);
            let gen_id = state.next_hook_gen;
            state.hooks.insert(
                addr,
                HookSlot {
                    gen_id,
                    attachment: None,
                },
            );
            Some(gen_id)
        } else {
            None
        };
        state.entries.insert(
            Arc::clone(&key),
            NameEntry {
                addr,
                protocol_id: P::PROTOCOL_ID,
                strong_ref: Box::new(actor),
                exported,
            },
        );
        match state.by_addr.entry(addr) {
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(AliasList::One(Arc::clone(&key)));
            }
            std::collections::hash_map::Entry::Occupied(mut slot) => {
                slot.get_mut().push(Arc::clone(&key));
            }
        }
        state.peak_len = state.peak_len.max(state.entries.len());
        Ok(PendingNameHook {
            hook_gen: install_gen,
            inserted_name: Some(key),
        })
    }

    /// Removes a local private (`exported == false`) name from the table.
    ///
    /// Rejects `exported == true` entries to prevent accidental unpublishing
    /// of remote services (SPEC §10.1 / Q78).
    pub(crate) fn unregister(&self, name: &str) -> Result<(), ActorError> {
        let cleanup = {
            let mut state = self.state.write().unwrap_or_else(|p| p.into_inner());
            let Some(entry) = state.entries.get(name) else {
                return Err(ActorError::with_message(
                    ErrorCode::UnknownActor,
                    format!("no local actor registered under name `{name}`"),
                ));
            };
            if entry.exported {
                return Err(ActorError::with_message(
                    ErrorCode::AlreadyPublished,
                    format!(
                        "name `{name}` is remotely exported; use `unpublish_named` instead of `unregister`"
                    ),
                ));
            }
            let removed = state.entries.remove(name).expect("entry verified present");
            let det = remove_alias_from_index(&mut state, removed.addr, name);
            state.maybe_shrink();
            NameTableCleanup {
                dropped: Some(removed.strong_ref),
                detached: det,
            }
        };
        // CRITICAL: Detach hook and drop strong `ActorRef<P>` strictly outside the lock
        // to prevent re-entrancy deadlock if dropping triggers `Unreachable` -> `on_terminate`.
        cleanup.run();
        Ok(())
    }

    /// Removes a remotely exported (`exported == true`) name, deferring hook
    /// detachment and strong-ref drop to the returned [`NameTableCleanup`] (`R5`).
    #[allow(dead_code)]
    pub(crate) fn remove_exported_deferred(
        &self,
        name: &str,
    ) -> Result<(ActorAddr, NameTableCleanup), ActorError> {
        let mut state = self.state.write().unwrap_or_else(|p| p.into_inner());
        let Some(entry) = state.entries.get(name) else {
            return Err(ActorError::with_message(
                ErrorCode::ActorNotExported,
                format!("no remotely exported actor under name `{name}`"),
            ));
        };
        if !entry.exported {
            return Err(ActorError::with_message(
                ErrorCode::ActorNotExported,
                format!("name `{name}` is locally registered but not remotely exported"),
            ));
        }
        let removed = state.entries.remove(name).expect("entry verified present");
        let det = remove_alias_from_index(&mut state, removed.addr, name);
        state.maybe_shrink();
        Ok((
            removed.addr,
            NameTableCleanup {
                dropped: Some(removed.strong_ref),
                detached: det,
            },
        ))
    }

    /// Removes a remotely exported (`exported == true`) name (used by S22 `unpublish_named`).
    #[allow(dead_code)]
    pub(crate) fn remove_exported(&self, name: &str) -> Result<ActorAddr, ActorError> {
        let (addr, cleanup) = self.remove_exported_deferred(name)?;
        cleanup.run();
        Ok(addr)
    }

    /// Removes a remotely exported (`exported == true`) name ONLY if it is
    /// still bound to `expected_addr`, deferring hook detach and strong-ref drop (`R5`).
    #[allow(dead_code)]
    pub(crate) fn remove_exported_if_addr_deferred(
        &self,
        name: &str,
        expected_addr: ActorAddr,
    ) -> Option<NameTableCleanup> {
        let mut state = self.state.write().unwrap_or_else(|p| p.into_inner());
        let matches = state
            .entries
            .get(name)
            .is_some_and(|e| e.exported && e.addr == expected_addr);
        if !matches {
            return None;
        }
        let removed = state.entries.remove(name).expect("entry verified present");
        let det = remove_alias_from_index(&mut state, removed.addr, name);
        state.maybe_shrink();
        Some(NameTableCleanup {
            dropped: Some(removed.strong_ref),
            detached: det,
        })
    }

    /// Removes any entry (local or exported) bound to `expected_addr` (used for
    /// immediate rollback when an actor enters `on_exit` mid-registration).
    fn remove_if_addr_deferred(
        &self,
        name: &str,
        expected_addr: ActorAddr,
    ) -> Option<NameTableCleanup> {
        let mut state = self.state.write().unwrap_or_else(|p| p.into_inner());
        let matches = state
            .entries
            .get(name)
            .is_some_and(|e| e.addr == expected_addr);
        if !matches {
            return None;
        }
        let removed = state.entries.remove(name).expect("entry verified present");
        let det = remove_alias_from_index(&mut state, removed.addr, name);
        state.maybe_shrink();
        Some(NameTableCleanup {
            dropped: Some(removed.strong_ref),
            detached: det,
        })
    }

    /// Removes a remotely exported (`exported == true`) name ONLY if it is
    /// still bound to `expected_addr`, preventing a dying actor's termination
    /// cleanup from deleting a concurrently re-published actor's binding.
    #[allow(dead_code)]
    pub(crate) fn remove_exported_if_addr(&self, name: &str, expected_addr: ActorAddr) -> bool {
        if let Some(cleanup) = self.remove_exported_if_addr_deferred(name, expected_addr) {
            cleanup.run();
            true
        } else {
            false
        }
    }

    /// Looks up a named actor (sees BOTH local and exported entries) and
    /// verifies `P::PROTOCOL_ID`.
    pub(crate) fn lookup<P: Protocol>(
        &self,
        name: &str,
    ) -> Result<Option<ActorRef<P>>, ActorError> {
        let state = self.state.read().unwrap_or_else(|p| p.into_inner());
        let Some(entry) = state.entries.get(name) else {
            return Ok(None);
        };
        if entry.protocol_id != P::PROTOCOL_ID {
            return Err(ActorError::with_message(
                ErrorCode::ProtocolMismatch,
                format!(
                    "actor `{name}` has protocol id {}, expected {} ({})",
                    entry.protocol_id,
                    P::PROTOCOL_ID,
                    P::WIRE_NAME
                ),
            ));
        }
        let cloned = entry
            .strong_ref
            .downcast_ref::<ActorRef<P>>()
            .cloned()
            .ok_or_else(|| ActorError::new(ErrorCode::ProtocolMismatch))?;
        Ok(Some(cloned))
    }

    /// Permanently closes the table and clears all remaining entries (detaching
    /// hooks and dropping strong refs strictly outside the lock).
    pub(crate) fn clear_all(&self) {
        let (dropped, detached): (Vec<Box<dyn Any + Send + Sync>>, Vec<TerminateAttachment>) = {
            let mut state = self.state.write().unwrap_or_else(|p| p.into_inner());
            state.closed = true;
            state.by_addr.clear();
            let det = state
                .hooks
                .drain()
                .filter_map(|(_, slot)| slot.attachment)
                .collect();
            let refs = state
                .entries
                .drain()
                .map(|(_, entry)| entry.strong_ref)
                .collect();
            state.entries.shrink_to_fit();
            state.by_addr.shrink_to_fit();
            state.hooks.shrink_to_fit();
            state.peak_len = 0;
            (refs, det)
        };
        for att in detached {
            att.detach();
        }
        drop(dropped);
    }

    /// Returns the number of currently registered names (for tests/diagnostics).
    #[allow(dead_code)]
    pub(crate) fn len(&self) -> usize {
        self.state
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .entries
            .len()
    }
}

fn remove_alias_from_index(
    state: &mut NameTableState,
    addr: ActorAddr,
    name: &str,
) -> Option<TerminateAttachment> {
    if let Some(aliases) = state.by_addr.get_mut(&addr)
        && aliases.remove_and_check_empty(name)
    {
        state.by_addr.remove(&addr);
        return state.hooks.remove(&addr).and_then(|slot| slot.attachment);
    }
    None
}

fn remove_all_for_addr(
    state_arc: &RwLock<NameTableState>,
    addr: ActorAddr,
) -> Vec<Box<dyn Any + Send + Sync>> {
    let mut state = state_arc.write().unwrap_or_else(|p| p.into_inner());
    state.hooks.remove(&addr);
    let Some(aliases) = state.by_addr.remove(&addr) else {
        return Vec::new();
    };
    let dropped = match aliases {
        AliasList::One(alias) => state
            .entries
            .remove(alias.as_ref())
            .map(|entry| vec![entry.strong_ref])
            .unwrap_or_default(),
        AliasList::Many(list) => {
            let mut out = Vec::with_capacity(list.len());
            for alias in list {
                if let Some(entry) = state.entries.remove(alias.as_ref()) {
                    out.push(entry.strong_ref);
                }
            }
            out
        }
    };
    state.maybe_shrink();
    dropped
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::{ActorId, CodecId, NodeId, ProtocolVersion};
    use crate::mailbox::WakeSlot;
    use crate::protocol::{Payload, stable_protocol_id};
    use crate::request::promise::RawReplyRoute;
    use crate::runtime::control_block::HostAnchor;

    #[derive(Debug)]
    enum DummyProto {
        Ping,
    }

    impl Protocol for DummyProto {
        const WIRE_NAME: &'static str = "raf.test.nametable.dummy";
        const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
        const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
        const CODEC_ID: CodecId = CodecId::WINCODE_SERDE;
        type BlockingMessage = Self;
        fn into_blocking_message(payload: Payload<Self>, _: Option<RawReplyRoute>) -> Self {
            match payload {
                Payload::Owned(v) => v,
                Payload::Shared(_) => Self::Ping,
            }
        }
    }

    #[test]
    fn unregister_rejects_exported_entries_while_remove_exported_succeeds() {
        let table = NameTable::new();
        let addr = ActorAddr::new(NodeId(1), ActorId(100));
        let (strong, _anchor) =
            HostAnchor::<DummyProto, ()>::allocate(addr, None, WakeSlot::new_async(), ());
        let actor_ref = ActorRef::from_local(strong);

        table
            .insert_entry("svc.remote".to_owned(), actor_ref.clone(), true)
            .unwrap();
        assert_eq!(
            table.unregister("svc.remote").unwrap_err().code,
            ErrorCode::AlreadyPublished
        );
        // Local lookup sees exported entries too!
        assert_eq!(
            table.lookup::<DummyProto>("svc.remote").unwrap().unwrap(),
            actor_ref
        );
        // Dedicated remove_exported succeeds!
        assert_eq!(table.remove_exported("svc.remote").unwrap(), addr);
        assert!(table.lookup::<DummyProto>("svc.remote").unwrap().is_none());
        assert_eq!(actor_ref.local_weak_header().on_terminate_len(), 0);
    }

    #[test]
    fn name_table_register_unregister_churn_leaves_zero_terminate_hooks() {
        let table = NameTable::new();
        let addr = ActorAddr::new(NodeId(1), ActorId(101));
        let (strong, _anchor) =
            HostAnchor::<DummyProto, ()>::allocate(addr, None, WakeSlot::new_async(), ());
        let actor_ref = ActorRef::from_local(strong);
        let hdr = actor_ref.local_weak_header();

        for i in 0..10_000u32 {
            let alias = format!("alias-{i}");
            table.register(alias.clone(), actor_ref.clone()).unwrap();
            assert_eq!(hdr.on_terminate_len(), 1);
            table.unregister(&alias).unwrap();
            assert_eq!(hdr.on_terminate_len(), 0);
        }

        // Multiple aliases share 1 hook; removing 1 keeps it, removing last detaches it.
        table.register("a1".to_owned(), actor_ref.clone()).unwrap();
        table.register("a2".to_owned(), actor_ref.clone()).unwrap();
        assert_eq!(hdr.on_terminate_len(), 1);
        table.unregister("a1").unwrap();
        assert_eq!(hdr.on_terminate_len(), 1);
        table.unregister("a2").unwrap();
        assert_eq!(hdr.on_terminate_len(), 0);

        // `clear_all()` also detaches every hook cleanly and seals the table (`R3`).
        table.register("b1".to_owned(), actor_ref.clone()).unwrap();
        assert_eq!(hdr.on_terminate_len(), 1);
        table.clear_all();
        assert_eq!(hdr.on_terminate_len(), 0);
        assert_eq!(
            table
                .register("post-shutdown".to_owned(), actor_ref.clone())
                .unwrap_err()
                .code,
            ErrorCode::ActorSystemShutdown
        );
        assert_eq!(hdr.on_terminate_len(), 0);
    }

    #[test]
    fn r2_name_table_rejects_closed_actor_in_on_exit_without_leaking_entry() {
        let table = NameTable::new();
        let addr = ActorAddr::new(NodeId(1), ActorId(102));
        let (strong, anchor) =
            HostAnchor::<DummyProto, ()>::allocate(addr, None, WakeSlot::new_async(), ());
        let actor_ref = ActorRef::from_local(strong);
        let hdr = actor_ref.local_weak_header();

        // Simulate `on_exit` window: `CLOSED_BIT` set (`upgrade() == None`) while
        // `terminated_reason` is still `None` (before `notify_terminated()`).
        anchor.header().mark_closed();
        assert!(actor_ref.downgrade().upgrade().is_none());

        let err = table
            .register("during-exit".to_owned(), actor_ref.clone())
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::UnknownActor);
        assert!(table.lookup::<DummyProto>("during-exit").unwrap().is_none());
        assert_eq!(hdr.on_terminate_len(), 0);
    }

    #[test]
    fn reg_b1_concurrent_multi_alias_on_exit_preserves_hook_for_surviving_alias() {
        let table = NameTable::new();
        let addr_a = ActorAddr::new(NodeId(1), ActorId(201));
        let (strong_a, anchor_a) =
            HostAnchor::<DummyProto, ()>::allocate(addr_a, None, WakeSlot::new_async(), ());
        let actor_a = ActorRef::from_local(strong_a);
        let hdr_a = actor_a.local_weak_header();

        // T1 inserts first alias (gets `hook_gen: Some(1)`) and releases lock
        // before calling `PendingNameHook::finish()`.
        let pending_a1 = table
            .insert_entry_deferred("alias-1".to_owned(), actor_a.clone(), false)
            .unwrap();
        // T2 concurrently registers a second alias (`hook_gen: None`) while `A` is live.
        table
            .register("alias-2".to_owned(), actor_a.clone())
            .unwrap();

        // `A` enters `on_exit` (`CLOSED_BIT = 1`, `terminated_reason = None`).
        anchor_a.header().mark_closed();

        // T1's `finish()` must fail with `UnknownActor`, roll back ONLY `"alias-1"`,
        // and install the live termination hook onto `hooks[A]` so `"alias-2"` is
        // NOT permanently leaked!
        let err = pending_a1.finish(&table, &actor_a).unwrap_err();
        assert_eq!(err.code, ErrorCode::UnknownActor);
        assert!(table.lookup::<DummyProto>("alias-1").unwrap().is_none());
        assert_eq!(
            table.lookup::<DummyProto>("alias-2").unwrap(),
            Some(actor_a.clone())
        );
        assert_eq!(
            hdr_a.on_terminate_len(),
            1,
            "surviving alias must retain its live termination hook"
        );

        // Once `A` completes `on_exit` -> `notify_terminated`, `"alias-2"` is cleaned up!
        anchor_a
            .header()
            .notify_terminated(&crate::ExitReason::Normal);
        assert!(table.lookup::<DummyProto>("alias-2").unwrap().is_none());
        assert_eq!(table.len(), 0);
        assert_eq!(hdr_a.on_terminate_len(), 0);

        // Replacement actor `B` can now reuse `"alias-2"` cleanly.
        let addr_b = ActorAddr::new(NodeId(1), ActorId(202));
        let (strong_b, _anchor_b) =
            HostAnchor::<DummyProto, ()>::allocate(addr_b, None, WakeSlot::new_async(), ());
        let actor_b = ActorRef::from_local(strong_b);
        table
            .register("alias-2".to_owned(), actor_b.clone())
            .unwrap();
        assert_eq!(
            table.lookup::<DummyProto>("alias-2").unwrap(),
            Some(actor_b)
        );
        table.unregister("alias-2").unwrap();
        assert_eq!(table.len(), 0);
    }

    #[test]
    fn reg_b3_idempotent_reregister_and_export_finish_prevent_premature_delete() {
        let table = NameTable::new();

        // 1. Idempotent re-register (`inserted_name == None`) failing during `on_exit`
        //    must NOT prematurely wipe the pre-existing entry before `notify_terminated`.
        let addr_a = ActorAddr::new(NodeId(1), ActorId(203));
        let (strong_a, anchor_a) =
            HostAnchor::<DummyProto, ()>::allocate(addr_a, None, WakeSlot::new_async(), ());
        let actor_a = ActorRef::from_local(strong_a);
        let hdr_a = actor_a.local_weak_header();

        table.register("svc.a".to_owned(), actor_a.clone()).unwrap();
        let dup_pending = table
            .insert_entry_deferred("svc.a".to_owned(), actor_a.clone(), false)
            .unwrap();
        anchor_a.header().mark_closed();
        assert_eq!(
            dup_pending.finish(&table, &actor_a).unwrap_err().code,
            ErrorCode::UnknownActor
        );
        assert_eq!(
            table.lookup::<DummyProto>("svc.a").unwrap(),
            Some(actor_a.clone())
        );
        assert_eq!(hdr_a.on_terminate_len(), 1);
        anchor_a
            .header()
            .notify_terminated(&crate::ExitReason::Normal);
        assert!(table.lookup::<DummyProto>("svc.a").unwrap().is_none());
        assert_eq!(hdr_a.on_terminate_len(), 0);

        // 2. `finish_for_export` leaves entry + hook intact so `ExportTable::rollback_failed_publish`
        //    can remove both `ExportTable` and `NameTable` atomically without split-brain.
        let addr_b = ActorAddr::new(NodeId(1), ActorId(204));
        let (strong_b, anchor_b) =
            HostAnchor::<DummyProto, ()>::allocate(addr_b, None, WakeSlot::new_async(), ());
        let actor_b = ActorRef::from_local(strong_b);
        let hdr_b = actor_b.local_weak_header();

        let export_pending = table
            .insert_entry_deferred("svc.exp".to_owned(), actor_b.clone(), true)
            .unwrap();
        anchor_b.header().mark_closed();
        assert_eq!(
            export_pending
                .finish_for_export(&table, &actor_b)
                .unwrap_err()
                .code,
            ErrorCode::UnknownActor
        );
        assert_eq!(
            table.lookup::<DummyProto>("svc.exp").unwrap(),
            Some(actor_b.clone())
        );
        assert_eq!(hdr_b.on_terminate_len(), 1);

        // Simulated atomic rollback under canonical `ExportTable -> NameTable` lock order:
        assert!(table.remove_exported_if_addr("svc.exp", addr_b));
        assert!(table.lookup::<DummyProto>("svc.exp").unwrap().is_none());
        assert_eq!(hdr_b.on_terminate_len(), 0);
        assert_eq!(table.len(), 0);
    }

    #[test]
    fn reg_p2_alias_list_transitions_and_large_spike_reclaim() {
        let table = NameTable::new();
        let addr = ActorAddr::new(NodeId(1), ActorId(205));
        let (strong, _anchor) =
            HostAnchor::<DummyProto, ()>::allocate(addr, None, WakeSlot::new_async(), ());
        let actor = ActorRef::from_local(strong);
        let hdr = actor.local_weak_header();

        // Exercise `AliasList::One -> Many -> One -> removed`.
        table.register("a1".to_owned(), actor.clone()).unwrap();
        table.register("a2".to_owned(), actor.clone()).unwrap();
        table.register("a3".to_owned(), actor.clone()).unwrap();
        assert_eq!(table.len(), 3);
        assert_eq!(hdr.on_terminate_len(), 1);
        table.unregister("a2").unwrap();
        table.unregister("a1").unwrap();
        assert_eq!(table.len(), 1);
        assert_eq!(hdr.on_terminate_len(), 1);
        table.unregister("a3").unwrap();
        assert_eq!(table.len(), 0);
        assert_eq!(hdr.on_terminate_len(), 0);

        // Large transient spike (> 2048) reclaims backing map capacity once drained.
        #[cfg(not(miri))]
        {
            const SPIKE: u64 = 4_200;
            let mut anchors = Vec::with_capacity(SPIKE as usize);
            for i in 0..SPIKE {
                let a_addr = ActorAddr::new(NodeId(1), ActorId(10_000 + i));
                let (s, anc) =
                    HostAnchor::<DummyProto, ()>::allocate(a_addr, None, WakeSlot::new_async(), ());
                table
                    .register(format!("spike-{i}"), ActorRef::from_local(s))
                    .unwrap();
                anchors.push(anc);
            }
            let peak_cap = table.state.read().unwrap().entries.capacity();
            assert!(peak_cap >= SPIKE as usize);

            // Draining down to 100 entries triggers non-empty shrink (`capacity >= 4096 && len*8 <= cap`).
            for i in 100..SPIKE {
                table.unregister(&format!("spike-{i}")).unwrap();
            }
            let mid_cap = table.state.read().unwrap().entries.capacity();
            assert!(
                mid_cap < peak_cap,
                "expected non-empty shrink from peak_cap={peak_cap}, got mid_cap={mid_cap}"
            );

            // Draining the rest leaves clean table with zero hooks.
            for i in 0..100 {
                table.unregister(&format!("spike-{i}")).unwrap();
            }
            assert_eq!(table.len(), 0);
            drop(anchors);
        }
    }
}
