//! Waiting for a slot, and offering one.

/// Where an operation stands that waits for a slot of the ring, or an entry that offers its own.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Place {
    /// It did not wait before, or offers none.
    #[default]
    New,
    /// The number it was given. It can have lost its place since, because it was woken or asked.
    Number(u64),
}

/// An entry in flight that nobody needs at times, and that can be started again, such as a multishot receive while no task receives. It keeps its
/// slot all the same, and offers it with [`WorkQueue::offer_slot`](super::WorkQueue::offer_slot).
pub trait Idle: 'static {
    /// An operation waits for a slot. If still nobody needs the entry, have it cancelled. Returns whether it is ending, so that its slot will be free
    /// soon. If not, the offer is over.
    ///
    /// Called while the ring's state is free.
    fn stop_if_idle(&self) -> bool;
}
