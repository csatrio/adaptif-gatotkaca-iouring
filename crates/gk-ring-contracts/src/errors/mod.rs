//! Every error the crates make themselves, as constants. Only what is known when it happens is made elsewhere: the errno the
//! kernel answers.

mod errno;
mod ring_error;

pub use self::{
    errno::{EAFNOSUPPORT, EAGAIN, EBUSY, ECANCELED},
    ring_error::RingError,
};
