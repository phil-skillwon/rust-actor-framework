//! Multicast and broadcast fan-out primitives: [`Multicaster<P>`],
//! [`BroadcastActor<P>`], [`BroadcastMessage<P>`], [`GroupRef<P>`], and
//! [`BroadcastReport`].

pub(crate) mod broadcast_actor;
pub(crate) mod multicaster;

pub use broadcast_actor::{BroadcastActor, BroadcastMessage, GroupRef, RAF_BROADCAST_MAGIC};
pub use multicaster::{BroadcastReport, Multicaster};
