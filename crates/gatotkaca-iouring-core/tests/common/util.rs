//! Small helpers for tests: pipes, sockets and the kind of an error.

use std::{
    io::{self, PipeReader, PipeWriter},
    net::{TcpListener, TcpStream},
};

pub fn pipe() -> io::Result<(PipeReader, PipeWriter)> {
    io::pipe()
}

/// The kind of a failure.
pub fn kind<T>(result: io::Result<T>) -> Option<io::ErrorKind> {
    result.err().map(|error| error.kind())
}

/// The errno of a failure.
pub fn errno<T>(result: io::Result<T>) -> Option<i32> {
    result.err().and_then(|error| error.raw_os_error())
}

pub fn tcp_pair() -> io::Result<(TcpStream, TcpStream)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let client = TcpStream::connect(listener.local_addr()?)?;
    Ok((client, listener.accept()?.0))
}
