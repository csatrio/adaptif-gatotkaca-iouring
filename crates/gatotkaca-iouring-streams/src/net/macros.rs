//! The macros that write out the methods shared by the sockets of `net`.

/// Methods that are those of the standard library.
macro_rules! as_std {
    ($std:ty: $($name:ident($($arg:ident: $ty:ty),*) -> $ok:ty;)*) => {$(
        #[doc = concat!("The method [`", stringify!($name), "`](", stringify!($std), "::", stringify!($name), ") of the standard library.")]
        pub fn $name(&self, $($arg: $ty),*) -> std::io::Result<$ok> {
            self.0.0.std.$name($($arg),*)
        }
    )*};
}

/// The way from and to the standard library, for a type that is nothing but its socket.
macro_rules! plain {
    ($name:ident, $std:ty) => {
        impl $name {
            as_std! { $std: take_error() -> Option<std::io::Error>; }

            /// Take over a socket of the standard library.
            pub fn from_std(ring: &gatotkaca_iouring_core::ring::Handle, socket: $std) -> std::io::Result<Self> {
                $crate::net::Socket::adopt(ring, socket).map(Self)
            }

            /// The socket of the standard library, or this handle again if it is not the only one: another holder, or an operation in
            /// flight, still needs it.
            pub fn into_std(self) -> Result<$std, Self> {
                self.0.into_std().map_err(Self)
            }

            /// Another file descriptor for the same socket, as in the standard library. They share its time limits and modes. For
            /// another handle [`Clone`] is enough, and costs no system call.
            pub fn try_clone(&self) -> std::io::Result<Self> {
                let shared = &self.0.0;
                Ok(Self($crate::net::Socket::with(&shared.ring, shared.std.try_clone()?, shared.modes.clone())))
            }
        }
    };
}

/// What every type has: `$name` around the type `$std`.
macro_rules! socket {
    ($name:ident, $std:ty, $address:ty) => {
        impl $name {
            /// Whether what would have to wait fails with `WouldBlock` instead, as in the standard library. Not what a socket needs to
            /// be used with a ring: nothing here blocks the thread.
            pub fn set_nonblocking(&self, nonblocking: bool) -> std::io::Result<()> {
                self.0.0.std.set_nonblocking(nonblocking)?;
                self.0.0.modes.non_blocking.set(nonblocking);
                Ok(())
            }

            as_std! { $std: local_addr() -> $address; }
        }

        /// Another handle of the same socket.
        impl Clone for $name {
            fn clone(&self) -> Self {
                Self(self.0.clone())
            }
        }

        impl std::fmt::Debug for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.0.fmt(f)
            }
        }

        // SAFETY: that of `Socket`.
        unsafe impl gatotkaca_iouring_contracts::target::AsTarget for $name {
            fn target(&self) -> gatotkaca_iouring_contracts::target::Target {
                self.0.target()
            }
        }

        impl std::os::fd::AsFd for $name {
            fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
                self.0.0.std.as_fd()
            }
        }

        impl std::os::fd::AsRawFd for $name {
            fn as_raw_fd(&self) -> std::os::fd::RawFd {
                self.0.0.std.as_raw_fd()
            }
        }
    };
}

/// As `plain`, for a socket with a feed: `$setting` turns it on, `$brought` is what it brings and `$take` the method that takes it.
macro_rules! fed {
    ($name:ident, $std:ty, $setting:literal, $brought:literal, $take:literal) => {
        impl $name {
            /// Take over a socket of the standard library.
            pub fn from_std(ring: &gatotkaca_iouring_core::ring::Handle, socket: $std) -> std::io::Result<Self> {
                $crate::net::Socket::adopt(ring, $crate::net::feed::Fed::new(ring, socket)).map(Self)
            }

            /// The socket of the standard library, or this handle again if it is not the only one: another holder, or an operation in
            /// flight, still needs it.
            ///
            #[doc = concat!("With `", $setting, "` it also comes back while that entry runs, which this stops, and while ", $brought, " wait that")]
            #[doc = concat!("it brought, or an error that is kept for the next call. So drive the ring, take those with [`", $take, "`](Self::", $take, ") in")]
            /// non-blocking mode, and try again.
            pub fn into_std(self) -> Result<$std, Self> {
                self.0.into_unfed().map_err(Self)
            }

            /// Another file descriptor for the same socket, as in the standard library. They share its time limits and modes, and the
            #[doc = concat!($brought, " that `", $setting, "` brought. For another handle [`Clone`] is enough, and costs no system call.")]
            pub fn try_clone(&self) -> std::io::Result<Self> {
                self.0.try_clone().map(Self)
            }

            #[doc = concat!("The method [`take_error`](", stringify!($std), "::take_error) of the standard library. An error that `", $setting, "` brought and")]
            /// that waits for the next call is taken first.
            pub fn take_error(&self) -> std::io::Result<Option<std::io::Error>> {
                match self.0.0.std.kept_error() {
                    Some(error) => Ok(Some(error)),
                    None => self.0.0.std.take_error(),
                }
            }
        }
    };
}

/// What all but the listeners have: limits of time.
macro_rules! limited {
    ($name:ident, $std:ty, $address:ty) => {
        impl $name {
            /// How long a receive waits, `None` for as long as it takes: after that it ends with `WouldBlock`, as in the standard library,
            /// and nothing that came is lost. Zero is an error. It counts from the first poll, for what starts after this call.
            pub fn set_read_timeout(&self, limit: Option<std::time::Duration>) -> std::io::Result<()> {
                self.0.0.std.set_read_timeout(limit)?;
                // As the kernel rounded it.
                self.0.0.modes.read_limit.set($crate::net::limit(self.0.0.std.read_timeout()?));
                Ok(())
            }

            /// The same for a send. One that sent a part by then tells how much.
            pub fn set_write_timeout(&self, limit: Option<std::time::Duration>) -> std::io::Result<()> {
                self.0.0.std.set_write_timeout(limit)?;
                self.0.0.modes.write_limit.set($crate::net::limit(self.0.0.std.write_timeout()?));
                Ok(())
            }

            as_std! { $std:
                read_timeout() -> Option<std::time::Duration>;
                write_timeout() -> Option<std::time::Duration>;
                peer_addr() -> $address;
            }
        }
    };
}

/// The methods of `Read` and `Write`, for a stream of bytes.
macro_rules! stream {
    ($name:ident) => {
        impl $name {
            /// Receive what is there, or wait for something, as `Read::read`. Returns how many bytes came, 0 once the peer has ended the
            /// stream. A buffer without room gives 0 too.
            pub async fn read<B: IoBufMut<By>, By: 'static>(&self, buf: B) -> BufResult<usize, B> {
                self.0.recv(buf, 0).await
            }

            /// As [`read`](Self::read) into several buffers, each after the one before is full, as `Read::read_vectored`. Those that nothing
            /// came for are empty then.
            pub async fn read_vectored<B: IoBufMut<By>, By: 'static>(&self, bufs: Vec<B>) -> BufResult<usize, Vec<B>> {
                self.0.recv_vectored(bufs).await
            }

            /// Fill the whole room of `buf`, as `Read::read_exact`. If the stream ends before, that is the error `UnexpectedEof`. What came
            /// before an error is in the buffer.
            ///
            /// A `Vec` or `BytesMut` can have more room than it was asked for: say how much with `buf.into_slice_mut(..n)`.
            pub async fn read_exact<B: IoBufMut<By> + IoBuf<By>, By: 'static>(&self, buf: B) -> BufResult<(), B> {
                self.0.read_exact(buf).await
            }

            /// Append all that comes until the stream ends, as `Read::read_to_end`. Returns how much that was. What came before an error is
            /// in the buffer.
            pub async fn read_to_end(&self, buf: Vec<u8>) -> BufResult<usize, Vec<u8>> {
                self.0.read_to_end(buf).await
            }

            /// Send the bytes of `buf`, as `Write::write`. Returns how many were taken: all, unless an error or the time limit came between,
            /// or the socket is in non-blocking mode.
            pub async fn write<B: IoBuf<By>, By: 'static>(&self, buf: B) -> BufResult<usize, B> {
                self.0.send(buf).await
            }

            /// As [`write`](Self::write), from several buffers one after the other, as `Write::write_vectored`.
            pub async fn write_vectored<B: IoBuf<By>, By: 'static>(&self, bufs: Vec<B>) -> BufResult<usize, Vec<B>> {
                self.0.send_vectored(bufs).await
            }

            /// Send all bytes of `buf`, as `Write::write_all`. After an error nothing tells how many were taken.
            pub async fn write_all<B: IoBuf<By>, By: 'static>(&self, buf: B) -> BufResult<(), B> {
                self.0.write_all(buf).await
            }
        }
    };
}

pub(super) use {as_std, fed, limited, plain, socket, stream};
