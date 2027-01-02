//! Filling a whole buffer, and writing all of one: the loops of `read_exact` and `write_all`, for files and for sockets.

use std::io;

use gatotkaca_iouring_contracts::{
    buf::{BufResult, IoBuf, IoBufMut, Slice},
    errors::RingError,
};

/// Call `read` with what is left of the room of `buf`, and how much it has read before, until all is full.
pub(crate) async fn fill<B: IoBufMut<By> + IoBuf<By>, By: 'static>(
    mut buf: B,
    mut read: impl AsyncFnMut(Slice<B, By>, usize) -> BufResult<usize, Slice<B, By>>,
) -> BufResult<(), B> {
    let (mut done, room) = (0, buf.bytes_total());
    while done < room {
        let part = match buf.into_slice_mut(done..room) {
            Ok(part) => part,
            Err(error) => return (Err(RingError::InvalidArgument.into()), error.into_inner()),
        };
        let (result, part) = read(part, done).await;
        buf = part.into_inner();
        match result {
            Ok(0) => return (Err(ended()), buf),
            Ok(n) => done += n,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return (Err(error), buf),
        }
    }
    (Ok(()), buf)
}

/// Call `write` with what is left of the bytes of `buf`, and how much it has written before, until all are.
pub(crate) async fn drain<B: IoBuf<By>, By: 'static>(
    mut buf: B,
    mut write: impl AsyncFnMut(Slice<B, By>, usize) -> BufResult<usize, Slice<B, By>>,
) -> BufResult<(), B> {
    let (mut done, len) = (0, buf.bytes_init());
    while done < len {
        let part = match buf.into_slice(done..len) {
            Ok(part) => part,
            Err(error) => return (Err(RingError::InvalidArgument.into()), error.into_inner()),
        };
        let (result, part) = write(part, done).await;
        buf = part.into_inner();
        match result {
            Ok(0) => return (Err(nothing_taken()), buf),
            Ok(n) => done += n,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return (Err(error), buf),
        }
    }
    (Ok(()), buf)
}

// Errors of the standard library with a text of their own, which only it can make without the heap: so taken from there. The other arm of
// each is never reached.

/// For a `read_exact` when there is no more.
fn ended() -> io::Error {
    match io::Read::read_exact(&mut io::empty(), &mut [0]) {
        Err(error) => error,
        Ok(()) => RingError::InvalidArgument.into(),
    }
}

/// For a `write_all` when nothing is taken.
fn nothing_taken() -> io::Error {
    match io::Write::write_all(&mut (&mut [][..]), &[0]) {
        Err(error) => error,
        Ok(()) => RingError::InvalidArgument.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_errors_are_those_of_the_standard_library() {
        let seen = [ended(), nothing_taken()].map(|error| (error.kind(), error.to_string()));
        let said = |kind, text: &str| (kind, text.to_owned());
        assert_eq!(
            seen,
            [
                said(io::ErrorKind::UnexpectedEof, "failed to fill whole buffer"),
                said(io::ErrorKind::WriteZero, "failed to write whole buffer")
            ]
        );
    }
}
