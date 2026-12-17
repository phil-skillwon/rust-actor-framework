//! Runtime ownership, system lifecycle, control blocks, clock, and detached tasks.

pub(crate) mod clock;
pub(crate) mod control_block;
pub(crate) mod detached;
pub(crate) mod introspection;
pub(crate) mod system;
pub(crate) mod timing_wheel;

pub use clock::{Clock, Scheduled, TimerAction};
pub use detached::{DetachedHandle, TaskFailed};
#[cfg(feature = "remote")]
pub use introspection::PeerSnapshot;
pub use introspection::SystemSnapshot;
pub use system::{ActorSystem, ShutdownSignal, Spawner};
