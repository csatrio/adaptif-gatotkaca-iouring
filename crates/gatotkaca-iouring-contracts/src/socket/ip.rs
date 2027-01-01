//! Options of the sockets of IPv4 (`_v4`) and IPv6 (`_v6`), TCP and UDP alike.

use super::{
    options::options,
    sys::{IPPROTO_IP, IPPROTO_IPV6},
    value::{flag, number},
};

options! {
    /// How many routers may pass on what is sent: 1 to 255.
    ttl_v4(hops: u32) => IPPROTO_IP, IP_TTL = 2, number(hops);
    /// How many routers may pass on what is sent: up to 255.
    unicast_hops_v6(hops: u32) => IPPROTO_IPV6, IPV6_UNICAST_HOPS = 16, number(hops);
    /// Drop what comes with fewer hops left than this. Only for TCP.
    min_ttl_v4(hops: u32) => IPPROTO_IP, IP_MINTTL = 21, number(hops);
    /// Drop what comes with fewer hops left than this. Only for TCP.
    min_hopcount_v6(hops: u32) => IPPROTO_IPV6, IPV6_MINHOPCOUNT = 73, number(hops);
    /// The type of service of what is sent: a byte, whose upper six bits are the DSCP. It changes the [`priority`](Self::priority) too.
    tos_v4(tos: u32) => IPPROTO_IP, IP_TOS = 1, number(tos);
    /// The traffic class of what is sent, as [`tos_v4`](Self::tos_v4).
    tclass_v6(class: u32) => IPPROTO_IPV6, IPV6_TCLASS = 67, number(class);
    /// Take only IPv6, so that another socket can have the same port for IPv4. If not, IPv4 comes here too, with mapped addresses.
    only_v6(on: bool) => IPPROTO_IPV6, IPV6_V6ONLY = 26, flag(on);
    /// Bind to an address that this machine does not have, or not yet.
    freebind_v4(on: bool) => IPPROTO_IP, IP_FREEBIND = 15, flag(on);
    /// Bind to an address that this machine does not have, or not yet.
    freebind_v6(on: bool) => IPPROTO_IPV6, IPV6_FREEBIND = 78, flag(on);
    /// Take connections and messages for any address, for a transparent proxy. Needs `CAP_NET_ADMIN` or `CAP_NET_RAW`.
    ip_transparent_v4(on: bool) => IPPROTO_IP, IP_TRANSPARENT = 19, flag(on);
    /// Take connections and messages for any address, for a transparent proxy. Needs `CAP_NET_ADMIN` or `CAP_NET_RAW`.
    ip_transparent_v6(on: bool) => IPPROTO_IPV6, IPV6_TRANSPARENT = 75, flag(on);
    /// Tell the type of service of each message, in its control data (`recvmsg(2)`).
    recv_tos_v4(on: bool) => IPPROTO_IP, IP_RECVTOS = 13, flag(on);
    /// Tell the traffic class of each message, in its control data (`recvmsg(2)`).
    recv_tclass_v6(on: bool) => IPPROTO_IPV6, IPV6_RECVTCLASS = 66, flag(on);
    /// Tell the hops left of each message, in its control data (`recvmsg(2)`).
    recv_hoplimit_v6(on: bool) => IPPROTO_IPV6, IPV6_RECVHOPLIMIT = 51, flag(on);
}
