//! What the kernel answered, and who is told.

mod answer;
mod owner;

pub use self::{
    answer::{Completion, F_MORE, more, to_result},
    owner::{Completions, Ends},
};
