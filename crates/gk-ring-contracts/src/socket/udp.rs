//! Options of UDP: messages to many, and many messages in one.

use std::{
    ffi::c_int,
    net::{Ipv4Addr, Ipv6Addr},
};

use super::{
    options::options,
    sys::{IPPROTO_IP, IPPROTO_IPV6, IPPROTO_UDP, SOL_SOCKET},
    value::{Value, fields, flag, number},
};

/// An interface, for the groups of IPv4.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Interface {
    /// The one the kernel picks by its routes.
    Any,
    /// The one that has this address.
    Address(Ipv4Addr),
    /// The one with this number (`if_nametoindex(3)`).
    Index(u32),
}

/// A `struct ip_mreqn`.
fn group(group: Ipv4Addr, interface: Interface) -> Value {
    let (address, index) = match interface {
        Interface::Any => (Ipv4Addr::UNSPECIFIED, 0),
        Interface::Address(address) => (address, 0),
        Interface::Index(index) => (Ipv4Addr::UNSPECIFIED, index),
    };
    let Ok(index) = c_int::try_from(index) else { return Value::Invalid };
    fields([&group.octets(), &address.octets(), &index.to_ne_bytes()])
}

/// A `struct ip_mreq_source`.
fn from_source(group: Ipv4Addr, source: Ipv4Addr, interface: Ipv4Addr) -> Value {
    fields([&group.octets(), &interface.octets(), &source.octets()])
}

/// A `struct ipv6_mreq`.
fn group_v6(group: Ipv6Addr, interface: u32) -> Value {
    let Ok(index) = c_int::try_from(interface) else { return Value::Invalid };
    fields([&group.octets(), &index.to_ne_bytes()])
}

options! {
    /// Allow messages to the broadcast address.
    broadcast(on: bool) => SOL_SOCKET, SO_BROADCAST = 6, flag(on);
    /// Cut each message that is longer than this into messages of this many bytes, below the program, where it is cheap. Zero: do not. One send
    /// can still have no more than 65507 bytes with IPv4.
    udp_segment(bytes: u16) => IPPROTO_UDP, UDP_SEGMENT = 103, number(bytes.into());
    /// Receive what is sent to the group.
    join_multicast_v4(multicast: Ipv4Addr, interface: Interface) => IPPROTO_IP, IP_ADD_MEMBERSHIP = 35, group(multicast, interface);
    /// Do so no longer.
    leave_multicast_v4(multicast: Ipv4Addr, interface: Interface) => IPPROTO_IP, IP_DROP_MEMBERSHIP = 36, group(multicast, interface);
    /// Receive what `source` sends to the group, on the interface with the address `interface`.
    join_ssm_v4(multicast: Ipv4Addr, source: Ipv4Addr, interface: Ipv4Addr) => IPPROTO_IP, IP_ADD_SOURCE_MEMBERSHIP = 39,
        from_source(multicast, source, interface);
    /// Do so no longer.
    leave_ssm_v4(multicast: Ipv4Addr, source: Ipv4Addr, interface: Ipv4Addr) => IPPROTO_IP, IP_DROP_SOURCE_MEMBERSHIP = 40,
        from_source(multicast, source, interface);
    /// Receive what is sent to the group, on the interface with this number. Zero: the one the kernel picks.
    join_multicast_v6(multicast: Ipv6Addr, interface: u32) => IPPROTO_IPV6, IPV6_ADD_MEMBERSHIP = 20, group_v6(multicast, interface);
    /// Do so no longer.
    leave_multicast_v6(multicast: Ipv6Addr, interface: u32) => IPPROTO_IPV6, IPV6_DROP_MEMBERSHIP = 21, group_v6(multicast, interface);
    /// Where messages to a group go out.
    multicast_if_v4(interface: Interface) => IPPROTO_IP, IP_MULTICAST_IF = 32, group(Ipv4Addr::UNSPECIFIED, interface);
    /// Where messages to a group go out: the interface with this number. Zero: the one the kernel picks.
    multicast_if_v6(interface: u32) => IPPROTO_IPV6, IPV6_MULTICAST_IF = 17, number(interface);
    /// How many routers may pass on messages to a group: up to 255. The kernel begins with 1, the local network.
    multicast_ttl_v4(hops: u32) => IPPROTO_IP, IP_MULTICAST_TTL = 33, number(hops);
    /// How many routers may pass on messages to a group: up to 255. The kernel begins with 1, the local network.
    multicast_hops_v6(hops: u32) => IPPROTO_IPV6, IPV6_MULTICAST_HOPS = 18, number(hops);
    /// Whether this machine receives its own messages to a group. On, to begin with.
    multicast_loop_v4(on: bool) => IPPROTO_IP, IP_MULTICAST_LOOP = 34, flag(on);
    /// Whether this machine receives its own messages to a group. On, to begin with.
    multicast_loop_v6(on: bool) => IPPROTO_IPV6, IPV6_MULTICAST_LOOP = 19, flag(on);
    /// Whether messages to groups come that only another socket of this machine has joined. On, to begin with.
    multicast_all_v4(on: bool) => IPPROTO_IP, IP_MULTICAST_ALL = 49, flag(on);
    /// Whether messages to groups come that only another socket of this machine has joined. On, to begin with.
    multicast_all_v6(on: bool) => IPPROTO_IPV6, IPV6_MULTICAST_ALL = 29, flag(on);
}
