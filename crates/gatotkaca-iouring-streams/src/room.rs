//! The memory of a stream: room for one chunk and no more.

use crate::{BytesMut, ring_bytes};

/// Memory with room for one chunk and no more: a `BytesMut` can have more than it was asked for.
pub(crate) type Room = gatotkaca_iouring_contracts::buf::Slice<BytesMut, ring_bytes::ForBytes>;
