use std::io;

use gatotkaca_iouring_contracts::errors::RingError;

use super::errors::{ended, no_address, nothing_taken};
use super::stop::Stopped;

#[test]
fn only_an_operation_that_was_stopped_ends_for_that_reason() {
    let because = || Stopped::Because(RingError::WouldBlock.into());
    let told = |stopped: Stopped, errno| stopped.tell::<()>(Err(io::Error::from_raw_os_error(errno))).map_err(|error| error.raw_os_error());
    for errno in [libc::ECANCELED, libc::EINTR] {
        assert_eq!(told(because(), errno), Err(Some(libc::EAGAIN)));
        assert_eq!(told(Stopped::No, errno), Err(Some(errno)));
    }
    assert_eq!(told(because(), libc::ECONNRESET), Err(Some(libc::ECONNRESET)), "an error of its own counts");
    assert!(matches!(because().tell(Ok(7)), Ok(7)), "and so does what it did");
}

#[test]
fn the_errors_of_the_standard_library_are_those_it_has() {
    let seen = [no_address(), ended(), nothing_taken()].map(|error| (error.kind(), error.to_string()));
    let said = |kind, text: &str| (kind, text.to_owned());
    assert_eq!(
        seen,
        [
            said(io::ErrorKind::InvalidInput, "could not resolve to any addresses"),
            said(io::ErrorKind::UnexpectedEof, "failed to fill whole buffer"),
            said(io::ErrorKind::WriteZero, "failed to write whole buffer"),
        ]
    );
}
