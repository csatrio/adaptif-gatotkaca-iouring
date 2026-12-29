//! Waiting for a time: until when, and who keeps the timers.

mod deadline;
mod timers;

pub use self::{
    deadline::Deadline,
    timers::{NoTimers, Timer, Timers},
};
