//! UDP socket implementation.
//!
//! UDP sockets wrap smoltcp datagram sockets with POSIX-style bind/connect,
//! per-address port ownership, connected-peer filtering, route-aware source
//! selection, and MSG_MORE corking for datagram coalescing.
//!
//! # Bind And Routing Semantics
//!
//! Public binds are checked through `SocketSetWrapper` so wildcard and specific
//! address conflicts match Linux expectations. When a socket is connected or
//! sends to a destination, the control plane selects the source address and
//! device binding from the route table unless the socket was explicitly bound
//! to a concrete local address/interface.
//!
//! # Datagram Semantics
//!
//! smoltcp stores UDP payload plus metadata, while the POSIX surface exposes
//! per-call source addresses, `MSG_TRUNC`, `MSG_PEEK`, `MSG_DONTWAIT`, and
//! `MSG_MORE`. This module is responsible for preserving message boundaries and
//! for filtering connected sockets to their expected peer.
//!
//! # Polling
//!
//! UDP send/recv operations request the unique protocol executor after socket
//! state changes. They do not run the interface poll loop directly.

use alloc::{
    boxed::Box,
    collections::VecDeque,
    sync::{Arc, Weak},
    vec,
    vec::Vec,
};
use core::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::atomic::{AtomicU8, Ordering},
    task::Waker,
};

use ax_io::prelude::*;
use ax_lazyinit::LazyLock;
use ax_sync::{Mutex, RawSpinLock};
use axpoll::{ExclusiveRegistrationSink, IoEvents, Pollable, SharedRegistrationSink};
use axpoll_set::PollSet;
use smoltcp::{
    iface::{SocketHandle, SocketSet},
    phy::PacketMeta,
    socket::udp::{self as smol, UdpMetadata},
    storage::PacketMetadata,
    wire::{IpAddress, IpEndpoint, IpListenEndpoint, IpProtocol},
};

use crate::{
    ConnectStatus, IpCmsg, NetError, NetResult, ReadinessVersion, RecvFlags, RecvOptions,
    SOCKET_SET, SendFlags, SendOptions, Shutdown, SocketAddrEx, SocketDeferPollWake, SocketOps,
    addr::allocate_ephemeral_port,
    config::{DeviceBinding, InterfaceId},
    consts::{
        UDP_RCVBUF_DEFAULT, UDP_RCVBUF_MAX_REQUEST, UDP_RCVBUF_MIN, UDP_RX_BUF_LEN, UDP_TX_BUF_LEN,
    },
    flush_egress,
    general::GeneralOptions,
    get_control, interface_by_id,
    ip_tos::{EgressIpTosKey, clear_egress_ip_tos, set_egress_ip_tos},
    options::{
        Configurable, GetSocketOption, Ipv4MulticastInterface, Ipv4MulticastMembership,
        SetSocketOption,
    },
    request_poll,
    rx_meta::{ReceivedTrafficClass, received_traffic_class},
};

const RCV_SHUTDOWN: u8 = 1;
const SEND_SHUTDOWN: u8 = 2;
const SHUTDOWN_MASK: u8 = RCV_SHUTDOWN | SEND_SHUTDOWN;

/// Applies Linux's `SO_RCVBUF` request-to-readback rule.
///
/// Linux clamps the request against `net.core.rmem_max`, doubles the result to
/// account for per-datagram kernel overhead, and floors it at
/// `SOCK_MIN_RCVBUF` (`2048 + sizeof(struct sk_buff)`, 2304 bytes on 64-bit).
/// `getsockopt(SO_RCVBUF)` reports that stored, doubled value. ax-net accounts
/// queued payload bytes only, so the value is used directly as the byte
/// capacity of the per-socket receive queue instead of being scaled by
/// `sk_buff` overhead.
fn effective_receive_buffer_capacity(request: usize) -> usize {
    request
        .min(UDP_RCVBUF_MAX_REQUEST)
        .saturating_mul(2)
        .max(UDP_RCVBUF_MIN)
}

/// One datagram drained out of smoltcp's fixed `UDP_RX_BUF_LEN` staging buffer.
struct RxDatagram {
    payload: Vec<u8>,
    meta: UdpMetadata,
}

/// Byte-accounted receive queue state.
#[derive(Default)]
struct RxQueueState {
    /// Effective `SO_RCVBUF` capacity in payload bytes.
    capacity: usize,
    /// Payload bytes currently queued.
    bytes: usize,
    datagrams: VecDeque<RxDatagram>,
}

/// POSIX-visible receive queue of one UDP socket.
///
/// smoltcp owns a fixed-size staging buffer per socket and drops datagrams when
/// that buffer is full. The queue below carries the user-visible receive
/// capacity: the protocol poller drains smoltcp into it, admitting a datagram
/// only while the queued payload fits under the effective `SO_RCVBUF`.
/// Shrinking `SO_RCVBUF` never discards datagrams that were already admitted
/// (matching Linux, where queued `sk_buff`s are unaffected by a smaller
/// `sk_rcvbuf`); it only makes later arrivals fail the admission check.
struct UdpRxQueue {
    state: Mutex<RxQueueState>,
}

impl UdpRxQueue {
    fn with_default_capacity() -> Self {
        Self {
            state: Mutex::new(RxQueueState {
                capacity: UDP_RCVBUF_DEFAULT,
                ..RxQueueState::default()
            }),
        }
    }

    fn set_capacity(&self, capacity: usize) {
        self.state.lock().capacity = capacity;
    }

    fn capacity(&self) -> usize {
        self.state.lock().capacity
    }

    fn is_empty(&self) -> bool {
        self.state.lock().datagrams.is_empty()
    }

    /// Admits datagrams in arrival order while the queued payload fits.
    ///
    /// This mirrors Linux `sock_queue_rcv_skb`: an arrival is dropped when the
    /// bytes already queued plus the new datagram exceed `sk_rcvbuf`.
    fn extend(&self, datagrams: impl IntoIterator<Item = RxDatagram>) {
        let mut state = self.state.lock();
        for datagram in datagrams {
            let len = datagram.payload.len();
            if state.bytes + len > state.capacity {
                trace!(
                    "UDP receive buffer full ({} + {} > {}), dropping datagram",
                    state.bytes, len, state.capacity
                );
                continue;
            }
            state.bytes += len;
            state.datagrams.push_back(datagram);
        }
    }

    fn pop(&self) -> Option<RxDatagram> {
        let mut state = self.state.lock();
        let datagram = state.datagrams.pop_front()?;
        state.bytes -= datagram.payload.len();
        Some(datagram)
    }

    fn peek(&self) -> Option<RxDatagram> {
        self.state
            .lock()
            .datagrams
            .front()
            .map(|datagram| RxDatagram {
                payload: datagram.payload.clone(),
                meta: datagram.meta,
            })
    }
}

/// One live receive queue registration: the smoltcp handle and its weak queue.
type UdpRxQueueRegistration = (SocketHandle, Weak<UdpRxQueue>);

/// Live byte-accounted UDP queues, keyed by their smoltcp socket handle.
static UDP_RX_QUEUES: LazyLock<Mutex<Vec<UdpRxQueueRegistration>>> =
    LazyLock::new(|| Mutex::new(Vec::new()));

fn register_rx_queue(handle: SocketHandle, queue: &Arc<UdpRxQueue>) {
    UDP_RX_QUEUES.lock().push((handle, Arc::downgrade(queue)));
}

fn unregister_rx_queue(handle: SocketHandle) {
    UDP_RX_QUEUES
        .lock()
        .retain(|(registered, _)| *registered != handle);
}

/// Drains every live UDP socket's smoltcp staging buffer into its queue.
///
/// The protocol executor calls this right after `Interface::poll`, so a
/// datagram smoltcp accepted is either admitted under the socket's effective
/// `SO_RCVBUF` or dropped before the next poll reuses the staging space. This
/// is what lets one socket queue more payload than the fixed staging buffer.
///
/// # Panics
///
/// Panics if a registered handle names a socket of another type. Handles are
/// unregistered in [`UdpSocket::drop`] before the smoltcp socket is removed,
/// and the registry keeps only weak references, so stale handles are pruned
/// before use.
pub(crate) fn pump_rx_queues<'a>(sockets: &mut SocketSet<'a>) {
    let mut queues = Vec::new();
    {
        let mut registered = UDP_RX_QUEUES.lock();
        registered.retain(|(_, queue)| queue.strong_count() > 0);
        for (handle, queue) in registered.iter() {
            if let Some(queue) = queue.upgrade() {
                queues.push((*handle, queue));
            }
        }
    }
    for (handle, queue) in queues {
        let drained = {
            let socket = sockets.get_mut::<smol::Socket<'a>>(handle);
            let mut drained = Vec::new();
            while let Ok((payload, meta)) = socket.recv() {
                drained.push(RxDatagram {
                    payload: Vec::from(payload),
                    meta,
                });
            }
            drained
        };
        queue.extend(drained);
    }
}

/// Buffered state for MSG_MORE corking: captures the target endpoint
/// and source address at the first MSG_MORE call so the merged datagram
/// is always delivered to the correct peer regardless of subsequent
/// calls' addresses.
struct CorkState {
    buf: Vec<u8>,
    remote: IpEndpoint,
    source: IpAddress,
}

#[derive(Default)]
struct Ipv4MulticastState {
    output: Ipv4MulticastInterface,
    memberships: Vec<(Ipv4Addr, InterfaceId)>,
}

/// A UDP socket that provides POSIX-like APIs.
pub struct UdpSocket {
    /// Handle into the global smoltcp socket set.
    handle: SocketHandle,
    /// Byte-accounted POSIX receive queue fed from smoltcp's staging buffer.
    rx: Arc<UdpRxQueue>,
    /// Serializes the multi-step public bind transaction.
    bind_lock: Mutex<()>,
    /// Bound local endpoint as exposed by POSIX socket calls.
    local_addr: Mutex<Option<IpEndpoint>>,
    /// Connected remote endpoint plus selected source address.
    peer_addr: Mutex<Option<(IpEndpoint, IpAddress)>>,
    /// Permanent shutdown bits, published before waking local waiters.
    shutdown_state: AtomicU8,

    /// Shared socket options and blocking helpers.
    general: GeneralOptions,
    /// Multiplexes protocol and timer wakeups to owned poll registrations.
    poll_state: Arc<PollSet>,
    /// Generation published for each socket readiness wake.
    readiness_version: ReadinessVersion,
    /// Egress IP_TOS policies registered for recently used UDP destinations.
    tos_keys: RawSpinLock<Vec<EgressIpTosKey>>,
    /// MSG_MORE corking state: captures endpoint at first MSG_MORE
    /// so the merged datagram always goes to the correct peer.
    // Linux serializes UDP corking with the process-context socket lock. This
    // state may remain held while the global protocol socket is contended, so
    // it must be sleepable rather than an IRQ-disabling raw spin lock.
    // It also serializes sends with write shutdown. When both are needed,
    // peer_addr precedes cork; neither lock may be held across poll wakeups.
    cork: Mutex<Option<CorkState>>,
    /// Membership changes precede service/socket-set locks; the poller never
    /// takes this lock. Each entry owns one shared interface membership.
    multicast: Mutex<Ipv4MulticastState>,
}

impl UdpSocket {
    /// Creates a new UDP socket.
    pub fn new() -> Self {
        let handle = SOCKET_SET.add(smol::Socket::new(
            smol::PacketBuffer::new(vec![PacketMetadata::EMPTY; 256], vec![0; UDP_RX_BUF_LEN]),
            smol::PacketBuffer::new(vec![PacketMetadata::EMPTY; 256], vec![0; UDP_TX_BUF_LEN]),
        ));
        let rx = Arc::new(UdpRxQueue::with_default_capacity());
        register_rx_queue(handle, &rx);
        Self {
            handle,
            rx,
            bind_lock: Mutex::new(()),
            local_addr: Mutex::new(None),
            peer_addr: Mutex::new(None),
            shutdown_state: AtomicU8::new(0),

            general: GeneralOptions::new(2, 2, 17), // SOCK_DGRAM
            poll_state: Arc::new(PollSet::new()),
            readiness_version: ReadinessVersion::new(),
            tos_keys: RawSpinLock::new(Vec::new()),
            cork: Mutex::new(None),
            multicast: Mutex::new(Ipv4MulticastState::default()),
        }
    }

    /// Returns the latest readiness wake generation for edge-triggered pollers.
    pub fn readiness_version(&self) -> u64 {
        self.readiness_version.current()
    }

    /// Restricts this socket to one interface for route selection.
    pub fn bind_device(&self, interface_id: InterfaceId) -> NetResult {
        if interface_by_id(interface_id).is_none() {
            return Err(NetError::NoSuchDevice);
        }
        self.general.set_device_binding(DeviceBinding {
            bound_if: Some(interface_id),
        });
        Ok(())
    }

    /// Borrows the underlying smoltcp UDP socket by handle.
    fn with_smol_socket<R>(&self, f: impl FnOnce(&mut smol::Socket) -> R) -> R {
        SOCKET_SET.with_socket_mut::<smol::Socket, _, _>(self.handle, f)
    }

    /// Applies `setsockopt(SO_RCVBUF)` with Linux's request-to-readback rule.
    ///
    /// Datagrams that smoltcp already accepted under the previous capacity are
    /// drained into the queue first, so a shrink never discards already
    /// admitted data. New arrivals are then admitted only while they fit under
    /// the new capacity.
    fn set_receive_buffer(&self, request: usize) {
        self.pump_staging();
        self.rx
            .set_capacity(effective_receive_buffer_capacity(request));
    }

    /// Moves datagrams smoltcp already accepted into the byte-accounted queue.
    ///
    /// The protocol poller normally does this through [`pump_rx_queues`] after
    /// every `Interface::poll`; sockets also do it on demand so a datagram is
    /// never left behind in the fixed staging buffer when no further poll runs.
    fn pump_staging(&self) {
        let drained = self.with_smol_socket(|socket| {
            let mut drained = Vec::new();
            while let Ok((payload, meta)) = socket.recv() {
                drained.push(RxDatagram {
                    payload: Vec::from(payload),
                    meta,
                });
            }
            drained
        });
        self.rx.extend(drained);
    }

    /// Returns the connected peer and cached source address.
    fn remote_endpoint(&self) -> NetResult<(IpEndpoint, IpAddress)> {
        let (endpoint, source) = match self.peer_addr.try_lock() {
            Some(addr) => addr.ok_or(NetError::NotConnected)?,
            None => return Err(NetError::NotConnected),
        };
        if endpoint.addr.is_multicast() {
            Ok((endpoint, self.send_source_for_remote(&endpoint.addr)?))
        } else {
            Ok((endpoint, source))
        }
    }

    /// Selects the source address used to reach `remote`.
    fn source_for_remote(&self, remote: &IpAddress) -> NetResult<IpAddress> {
        Ok(get_control()
            .select_route_with_binding(remote, self.general.device_binding())?
            .source)
    }

    fn send_source_for_remote(&self, remote: &IpAddress) -> NetResult<IpAddress> {
        if let IpAddress::Ipv4(group) = remote
            && group.is_multicast()
        {
            let output = self.multicast.lock().output;
            return self
                .resolve_multicast_interface(*group, output)
                .map(|(_, source)| source);
        }
        if let Some(local_ep) = *self.local_addr.lock()
            && !local_ep.addr.is_multicast()
            && !local_ep.addr.is_unspecified()
        {
            Ok(local_ep.addr)
        } else {
            self.source_for_remote(remote)
        }
    }

    fn source_and_binding_update_for_remote(
        &self,
        remote: &IpAddress,
    ) -> NetResult<(IpAddress, bool)> {
        if remote.is_multicast() {
            return Ok((self.send_source_for_remote(remote)?, false));
        }
        if let Some(local_ep) = *self.local_addr.lock()
            && !local_ep.addr.is_multicast()
            && !local_ep.addr.is_unspecified()
        {
            Ok((local_ep.addr, false))
        } else {
            Ok((self.source_for_remote(remote)?, true))
        }
    }

    fn track_egress_ip_tos(&self, local_addr: Option<IpAddress>, remote: IpEndpoint) {
        let tos = self.general.ip_tos();
        if tos == 0 {
            return;
        }
        let Some(local_addr) = local_addr else {
            return;
        };
        let Some(local) = self.local_addr.lock().map(|endpoint| IpEndpoint {
            addr: local_addr,
            port: endpoint.port,
        }) else {
            return;
        };
        let Some(key) = EgressIpTosKey::exact(IpProtocol::Udp, local, remote) else {
            return;
        };

        let mut keys = self.tos_keys.lock();
        if !keys.contains(&key) {
            keys.push(key);
        }
        set_egress_ip_tos(key, tos);
    }

    fn sync_tracked_egress_ip_tos(&self) {
        let tos = self.general.ip_tos();
        for key in self.tos_keys.lock().iter().copied() {
            set_egress_ip_tos(key, tos);
        }
    }

    fn clear_tracked_egress_ip_tos(&self) {
        for key in self.tos_keys.lock().drain(..) {
            clear_egress_ip_tos(key);
        }
    }

    fn resolve_multicast_interface(
        &self,
        group: Ipv4Addr,
        selection: Ipv4MulticastInterface,
    ) -> NetResult<(InterfaceId, IpAddress)> {
        let binding = self.general.device_binding();
        let selected = if let Some(interface_id) = selection.interface {
            Some(interface_id)
        } else if !selection.address.is_unspecified() {
            get_control()
                .local_binding_for(&IpListenEndpoint {
                    addr: Some(IpAddress::Ipv4(selection.address)),
                    port: 0,
                })?
                .bound_if
        } else {
            binding.bound_if
        };
        let interface_id = match selected {
            Some(interface_id) => interface_id,
            None => get_control().select_route(&IpAddress::Ipv4(group))?.interface_id,
        };
        if binding.bound_if.is_some_and(|bound| bound != interface_id) {
            return Err(NetError::InvalidInput);
        }
        let interface = interface_by_id(interface_id).ok_or(NetError::NoSuchDevice)?;
        let source = interface.ipv4.ok_or(NetError::NoSuchDeviceOrAddress)?.address.address();
        Ok((interface_id, IpAddress::Ipv4(source)))
    }

    fn add_ipv4_membership(&self, request: Ipv4MulticastMembership) -> NetResult {
        if !request.group.is_multicast() {
            return Err(NetError::InvalidInput);
        }
        let (interface_id, _) =
            self.resolve_multicast_interface(request.group, request.interface)?;
        let mut multicast = self.multicast.lock();
        let membership = (request.group, interface_id);
        if multicast.memberships.contains(&membership) {
            return Err(NetError::AddrInUse);
        }
        crate::get_service().join_ipv4_multicast(request.group, interface_id)?;
        multicast.memberships.push(membership);
        drop(multicast);
        request_poll();
        Ok(())
    }

    fn drop_ipv4_membership(&self, request: Ipv4MulticastMembership) -> NetResult {
        if !request.group.is_multicast() {
            return Err(NetError::InvalidInput);
        }
        let interface_id = if request.interface == Ipv4MulticastInterface::default() {
            None
        } else {
            Some(self.resolve_multicast_interface(request.group, request.interface)?.0)
        };
        let mut multicast = self.multicast.lock();
        let index = multicast.memberships.iter().position(|(group, id)| {
            *group == request.group && interface_id.is_none_or(|selected| selected == *id)
        }).ok_or(NetError::NoSuchDeviceOrAddress)?;
        let (group, interface_id) = multicast.memberships.swap_remove(index);
        crate::get_service().leave_ipv4_multicast(group, interface_id);
        drop(multicast);
        request_poll();
        Ok(())
    }

    fn leave_ipv4_memberships(&self) {
        let memberships = core::mem::take(&mut self.multicast.lock().memberships);
        if memberships.is_empty() {
            return;
        }
        {
            let mut service = crate::get_service();
            for (group, interface_id) in memberships {
                service.leave_ipv4_multicast(group, interface_id);
            }
        }
        request_poll();
    }
}

impl Configurable for UdpSocket {
    fn get_option_inner(&self, option: &mut GetSocketOption) -> NetResult<bool> {
        use GetSocketOption as O;

        if self.general.get_option_inner(option)? {
            return Ok(true);
        }
        match option {
            O::Ttl(ttl) => {
                self.with_smol_socket(|socket| {
                    **ttl = socket.hop_limit().unwrap_or(64);
                });
            }
            O::SendBuffer(size) => {
                **size = UDP_TX_BUF_LEN;
            }
            O::ReceiveBuffer(size) => {
                **size = self.rx.capacity();
            }
            O::Ipv4MulticastInterface(interface) => {
                **interface = self.multicast.lock().output;
            }
            O::Ipv4MulticastTtl(ttl) => {
                **ttl = self.with_smol_socket(|socket| socket.multicast_hop_limit());
            }
            O::Ipv4MulticastLoop(enabled) => {
                **enabled = self.with_smol_socket(|socket| socket.multicast_loop());
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    fn set_option_inner(&self, option: SetSocketOption) -> NetResult<bool> {
        use SetSocketOption as O;

        if let O::IpTos(tos) = option {
            self.general.set_ip_tos(*tos);
            self.sync_tracked_egress_ip_tos();
            return Ok(true);
        }

        // The generic option layer accepts the buffer options as no-ops for
        // transports with fixed buffers; UDP owns a real traffic-independent
        // receive queue, so its capacity is applied here instead.
        if let O::ReceiveBuffer(request) = option {
            self.set_receive_buffer(*request);
            return Ok(true);
        }

        if self.general.set_option_inner(option)? {
            return Ok(true);
        }
        match option {
            O::Ttl(ttl) => {
                self.with_smol_socket(|socket| {
                    socket.set_hop_limit(Some(*ttl));
                });
            }
            O::Ipv4MulticastInterface(interface) => {
                if *interface != Ipv4MulticastInterface::default() {
                    self.resolve_multicast_interface(Ipv4Addr::new(224, 0, 0, 1), *interface)?;
                }
                self.multicast.lock().output = *interface;
            }
            O::Ipv4MulticastTtl(ttl) => {
                self.with_smol_socket(|socket| socket.set_multicast_hop_limit(*ttl));
            }
            O::Ipv4MulticastLoop(enabled) => {
                self.with_smol_socket(|socket| socket.set_multicast_loop(*enabled));
            }
            O::AddIpv4Membership(request) => self.add_ipv4_membership(*request)?,
            O::DropIpv4Membership(request) => self.drop_ipv4_membership(*request)?,
            _ => return Ok(false),
        }
        Ok(true)
    }
}
impl SocketOps for UdpSocket {
    /// Binds the UDP socket and records public port ownership.
    fn bind(&self, local_addr: SocketAddrEx) -> NetResult {
        let mut local_addr = local_addr.into_ip()?;
        let _bind_guard = self.bind_lock.lock();

        if self.local_addr.lock().is_some() {
            return Err(NetError::InvalidInput);
        }
        if local_addr.port() == 0 {
            local_addr.set_port(get_ephemeral_port()?);
        }

        let local_endpoint = IpEndpoint::from(local_addr);
        let endpoint = IpListenEndpoint {
            addr: (!local_endpoint.addr.is_unspecified()).then_some(local_endpoint.addr),
            port: local_endpoint.port,
        };
        let binding = if endpoint.addr.is_some_and(|address| address.is_multicast()) {
            DeviceBinding::default()
        } else {
            get_control().local_binding_for(&endpoint)?
        };

        self.with_smol_socket(|socket| {
            socket.bind(endpoint).map_err(|e| match e {
                smol::BindError::InvalidState => NetError::InvalidInput,
                smol::BindError::Unaddressable => NetError::ConnectionRefused,
            })
        })?;
        if let Err(err) = SOCKET_SET.udp_bind(
            self.handle,
            local_endpoint.addr,
            local_endpoint.port,
            self.general.reuse_port(),
            self.general.reuse_address(),
        ) {
            self.with_smol_socket(|socket| socket.close());
            return Err(err);
        }
        if binding.bound_if.is_some() {
            self.general.set_device_binding(binding);
        }

        *self.local_addr.lock() = Some(local_endpoint);
        info!("UDP socket {}: bound on {}", self.handle, endpoint);
        Ok(())
    }

    /// Stores a default peer and source address for connected UDP semantics.
    fn start_connect(&self, remote_addr: SocketAddrEx) -> NetResult<ConnectStatus> {
        let remote_addr = remote_addr.into_ip()?;
        let mut guard = self.peer_addr.lock();

        if self.local_addr.lock().is_none() {
            self.bind(SocketAddrEx::Ip(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                0,
            )))?;
        }

        let remote_addr = IpEndpoint::from(remote_addr);
        let local_port = self.local_addr.lock().map_or(0, |endpoint| endpoint.port);
        let (src, should_update_binding) =
            self.source_and_binding_update_for_remote(&remote_addr.addr)?;

        *guard = Some((remote_addr, src));

        if should_update_binding {
            self.general
                .set_device_binding(get_control().local_binding_for(&IpListenEndpoint {
                    addr: Some(src),
                    port: local_port,
                })?);
        }

        debug!("UDP socket {}: connected to {}", self.handle, remote_addr);
        Ok(ConnectStatus::Connected)
    }

    /// Sends one datagram, or appends to/flushed a MSG_MORE corked datagram.
    fn try_send(&self, mut src: impl Read + IoBuf, options: &mut SendOptions) -> NetResult<usize> {
        // MSG_OOB is only valid on stream sockets (SOCK_STREAM), not DGRAM.
        if options.flags.contains(SendFlags::OOB) {
            return Err(NetError::OperationNotSupported);
        }

        if self.local_addr.lock().is_none() {
            self.bind(SocketAddrEx::Ip(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                0,
            )))?;
        }
        // MSG_MORE buffers one datagram, bounded by its IP/UDP length fields
        // as well as the socket's TX capacity.
        let more = options.flags.contains(SendFlags::MORE);

        if more {
            let (remote_addr, source_addr) = match options.to.clone() {
                Some(addr) => {
                    let addr = IpEndpoint::from(addr.into_ip()?);
                    let src = self.send_source_for_remote(&addr.addr)?;
                    (addr, src)
                }
                None => match self.remote_endpoint() {
                    Ok((endpoint, src)) => (endpoint, src),
                    Err(_) => return Err(NetError::DestAddrRequired),
                },
            };
            if remote_addr.port == 0 || remote_addr.addr.is_unspecified() {
                return Err(NetError::InvalidInput);
            }
            let mut cork = self.cork.lock();
            let remote = cork.as_ref().map_or(remote_addr, |pending| pending.remote);
            let previous = cork.as_ref().map_or(0, |pending| pending.buf.len());
            let len = src.remaining();
            let total = previous.checked_add(len).ok_or(NetError::MessageTooLong)?;
            if total > max_payload_len(remote.addr) {
                return Err(NetError::MessageTooLong);
            }
            if self.shutdown_state.load(Ordering::Acquire) & SEND_SHUTDOWN != 0 {
                return Err(NetError::BrokenPipe);
            }
            let mut tmp = alloc::vec![0u8; len];
            let read = src.read(&mut tmp)?;
            if cork.is_none() {
                *cork = Some(CorkState {
                    buf: tmp[..read].to_vec(),
                    remote: remote_addr,
                    source: source_addr,
                });
            } else {
                cork.as_mut().unwrap().buf.extend_from_slice(&tmp[..read]);
            }
            return Ok(read);
        }

        // Resolve destination for direct send or cork flush.
        // None means unconnected socket without explicit destination;
        // the poller closure checks cork before demanding an address.
        let resolved = match options.to.clone() {
            Some(addr) => {
                let addr = IpEndpoint::from(addr.into_ip()?);
                let src = self.send_source_for_remote(&addr.addr)?;
                Some((addr, src))
            }
            None => self.remote_endpoint().ok(),
        };

        request_poll();
        let mut cork_guard = self.cork.lock();
        // When flushing corked data, always use the endpoint captured
        // at the first MSG_MORE call (matching Linux semantics).
        let (endpoint, local_addr, payload_len) = if let Some(ref c) = *cork_guard {
            let total = c
                .buf
                .len()
                .checked_add(src.remaining())
                .ok_or(NetError::MessageTooLong)?;
            if total > max_payload_len(c.remote.addr) {
                return Err(NetError::MessageTooLong);
            }
            (c.remote, Some(c.source), total)
        } else {
            match resolved {
                Some((remote, source)) => {
                    if remote.port == 0 || remote.addr.is_unspecified() {
                        return Err(NetError::InvalidInput);
                    }
                    if src.remaining() > max_payload_len(remote.addr) {
                        return Err(NetError::MessageTooLong);
                    }
                    (remote, Some(source), src.remaining())
                }
                None => return Err(NetError::DestAddrRequired),
            }
        };
        if self.shutdown_state.load(Ordering::Acquire) & SEND_SHUTDOWN != 0 {
            return Err(NetError::BrokenPipe);
        }
        let result = self.with_smol_socket(|socket| {
            if !socket.is_open() {
                // not connected
                Err(NetError::NotConnected)
            } else if !socket.can_send() {
                Err(NetError::WouldBlock)
            } else {
                self.track_egress_ip_tos(local_addr, endpoint);
                // UDP allows zero-length payloads (IP header + UDP header only).
                if payload_len == 0 {
                    socket
                        .send(
                            0,
                            UdpMetadata {
                                endpoint,
                                local_address: local_addr,
                                meta: PacketMeta::default(),
                            },
                        )
                        .map_err(|e| match e {
                            smol::SendError::BufferFull => NetError::WouldBlock,
                            smol::SendError::Unaddressable => NetError::ConnectionRefused,
                        })?;
                    *cork_guard = None;
                    return Ok(0);
                }
                let buf = socket
                    .send(
                        payload_len,
                        UdpMetadata {
                            endpoint,
                            local_address: local_addr,
                            meta: PacketMeta::default(),
                        },
                    )
                    .map_err(|e| match e {
                        smol::SendError::BufferFull => NetError::WouldBlock,
                        smol::SendError::Unaddressable => NetError::ConnectionRefused,
                    })?;
                let mut total_written = 0;
                let mut cur_read = 0;
                if let Some(ref c) = *cork_guard {
                    let n = c.buf.len().min(buf.len());
                    buf[..n].copy_from_slice(&c.buf[..n]);
                    total_written += n;
                }
                if total_written < buf.len() {
                    cur_read = src.read(&mut buf[total_written..])?;
                    total_written += cur_read;
                }
                assert_eq!(total_written, buf.len());
                // Success — clear cork state.
                *cork_guard = None;
                // Return only bytes consumed from the *current* user buffer.
                Ok(cur_read)
            }
        })?;
        request_poll();
        Ok(result)
    }

    /// Receives one datagram while honoring peer filters and recv flags.
    fn try_recv(&self, mut dst: impl Write, options: &mut RecvOptions) -> NetResult<usize> {
        enum ExpectedRemote<'a> {
            Any(&'a mut SocketAddrEx),
            AnyDiscard,
            Expecting(IpEndpoint),
        }
        let mut expected_remote = match options.from.as_deref_mut() {
            Some(addr) => ExpectedRemote::Any(addr),
            None => match self.remote_endpoint() {
                Ok((endpoint, _)) => ExpectedRemote::Expecting(endpoint),
                Err(_) => ExpectedRemote::AnyDiscard,
            },
        };

        request_poll();
        self.pump_staging();

        let peek = options.flags.contains(RecvFlags::PEEK);
        let received = if peek { self.rx.peek() } else { self.rx.pop() };
        let Some(received) = received else {
            // Linux dequeues datagrams before considering SHUT_RD. Its
            // empty-queue EOF path is reached only by blocking receives;
            // MSG_DONTWAIT and O_NONBLOCK still report EAGAIN.
            if self.shutdown_state.load(Ordering::Acquire) & RCV_SHUTDOWN != 0
                && !self.general.nonblocking()
                && !options.flags.contains(RecvFlags::DONTWAIT)
            {
                if let Some(no_source) = options.no_source.as_deref_mut() {
                    *no_source = true;
                }
                return Ok(0);
            }
            return Err(NetError::WouldBlock);
        };

        match &mut expected_remote {
            ExpectedRemote::Any(remote_addr) => {
                **remote_addr = SocketAddrEx::Ip(received.meta.endpoint.into());
            }
            ExpectedRemote::AnyDiscard => {
                // recv() with no addr buffer and no peer — accept from any
            }
            ExpectedRemote::Expecting(expected) => {
                if (!expected.addr.is_unspecified() && expected.addr != received.meta.endpoint.addr)
                    || (expected.port != 0 && expected.port != received.meta.endpoint.port)
                {
                    return Err(NetError::WouldBlock);
                }
            }
        }
        if let Some(no_source) = options.no_source.as_deref_mut() {
            *no_source = false;
        }

        let read = dst.write(&received.payload)?;
        if read < received.payload.len() {
            warn!(
                "UDP message truncated: {} -> {} bytes",
                received.payload.len(),
                read
            );
            if let Some(ref mut truncated) = options.truncated {
                **truncated = true;
            }
        }

        if let Some(cmsg) = options.cmsg.as_deref_mut()
            && let Some(traffic_class) = received_traffic_class(received.meta.meta)
        {
            match traffic_class {
                ReceivedTrafficClass::Ipv4(tos) if self.general.recv_traffic_class() => {
                    cmsg.push(Box::new(IpCmsg::Ipv6TrafficClass(tos)));
                }
                ReceivedTrafficClass::Ipv4(tos) if self.general.recv_tos() => {
                    cmsg.push(Box::new(IpCmsg::Ipv4Tos(tos)));
                }
                ReceivedTrafficClass::Ipv6(tclass) if self.general.recv_traffic_class() => {
                    cmsg.push(Box::new(IpCmsg::Ipv6TrafficClass(tclass)));
                }
                _ => {}
            }
        }

        Ok(if options.flags.contains(RecvFlags::TRUNCATE) {
            received.payload.len()
        } else {
            read
        })
    }

    fn local_addr(&self) -> NetResult<SocketAddrEx> {
        match self.local_addr.try_lock() {
            Some(addr) => addr
                .map(Into::into)
                .map(SocketAddrEx::Ip)
                .ok_or(NetError::NotConnected),
            None => Err(NetError::NotConnected),
        }
    }

    fn peer_addr(&self) -> NetResult<SocketAddrEx> {
        self.remote_endpoint()
            .map(|it| it.0.into())
            .map(SocketAddrEx::Ip)
    }

    fn shutdown(&self, how: Shutdown) -> NetResult {
        let mut shutdown = 0;
        if how.has_read() {
            shutdown |= RCV_SHUTDOWN;
        }
        if how.has_write() {
            shutdown |= SEND_SHUTDOWN;
        }
        let connected = {
            let peer = self.peer_addr.lock();
            let mut cork = self.cork.lock();
            if how.has_write() {
                *cork = None;
            }
            self.shutdown_state.fetch_or(shutdown, Ordering::Release);
            peer.is_some()
        };

        let mut events = IoEvents::empty();
        events.set(IoEvents::IN | IoEvents::RDHUP, how.has_read());
        events.set(IoEvents::OUT, how.has_write());
        events.set(
            IoEvents::HUP,
            self.shutdown_state.load(Ordering::Acquire) == SHUTDOWN_MASK,
        );
        self.readiness_version.publish();
        // SAFETY: permanent state is published and no socket lock is held.
        // Every blocked receiver must observe EOF, including exclusive ones.
        unsafe { self.poll_state.wake_all(events) };

        // Linux inet_shutdown applies the flags and wakes waiters even when
        // an unconnected UDP socket reports ENOTCONN to the shutdown caller.
        if connected {
            Ok(())
        } else {
            Err(NetError::NotConnected)
        }
    }
}

impl Pollable for UdpSocket {
    fn poll(&self) -> IoEvents {
        request_poll();
        let shutdown = self.shutdown_state.load(Ordering::Acquire);
        let mut smol_recv = false;
        let mut smol_send = false;
        self.with_smol_socket(|socket| {
            smol_recv = socket.can_recv();
            smol_send = socket.can_send();
        });
        // SOCKET_SET is taken before the receive queue in every path that
        // needs both, so metadata that has not been pumped yet is visible in
        // the smoltcp staging buffer, and admitted data in the queue.
        let mut events = IoEvents::empty();
        events.set(
            IoEvents::IN,
            smol_recv || !self.rx.is_empty() || shutdown & RCV_SHUTDOWN != 0,
        );
        events.set(IoEvents::OUT, smol_send || shutdown & SEND_SHUTDOWN != 0);
        events.set(IoEvents::RDHUP, shutdown & RCV_SHUTDOWN != 0);
        events.set(IoEvents::HUP, shutdown == SHUTDOWN_MASK);
        events
    }

    unsafe fn register_shared(&self, sink: &mut dyn SharedRegistrationSink, events: IoEvents) {
        unsafe { sink.register_shared(&self.poll_state, events) };
        self.arm_poll_sources(events);
    }

    unsafe fn register_exclusive(
        &self,
        sink: &mut dyn ExclusiveRegistrationSink,
        events: IoEvents,
    ) {
        unsafe { sink.register_exclusive(&self.poll_state, events) };
        self.arm_poll_sources(events);
    }
}

impl UdpSocket {
    fn arm_poll_sources(&self, events: IoEvents) {
        self.with_smol_socket(|socket| {
            if events.contains(IoEvents::IN) {
                socket.register_recv_waker(&Waker::from(Arc::new(SocketDeferPollWake::new(
                    self.poll_state.clone(),
                    IoEvents::IN,
                    self.readiness_version.clone(),
                ))));
            }
            if events.contains(IoEvents::OUT) {
                socket.register_send_waker(&Waker::from(Arc::new(SocketDeferPollWake::new(
                    self.poll_state.clone(),
                    IoEvents::OUT,
                    self.readiness_version.clone(),
                ))));
            }
        });
        if events.intersects(IoEvents::IN | IoEvents::OUT) {
            self.general
                .register_waker(&Waker::from(Arc::new(SocketDeferPollWake::new(
                    self.poll_state.clone(),
                    events,
                    self.readiness_version.clone(),
                ))));
        }
    }
}

impl Default for UdpSocket {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for UdpSocket {
    fn drop(&mut self) {
        // Dispatch any datagram still queued in the TX buffer to its destination
        // while the socket is still open, so a send immediately followed by close
        // is not lost (Linux keeps the datagram in the peer's receive buffer).
        // smoltcp's `close()` drops the send buffer, so this must run before it.
        flush_egress();
        self.with_smol_socket(|socket| socket.close());
        self.leave_ipv4_memberships();
        self.clear_tracked_egress_ip_tos();
        // Unregister before removing the socket so a concurrent pump can never
        // observe a handle that no longer names a UDP socket.
        unregister_rx_queue(self.handle);
        SOCKET_SET.remove(self.handle);
    }
}

fn get_ephemeral_port() -> NetResult<u16> {
    allocate_ephemeral_port(|port| {
        SOCKET_SET.udp_port_available(IpAddress::Ipv4(Ipv4Addr::UNSPECIFIED), port)
    })
}

fn max_payload_len(remote: IpAddress) -> usize {
    // IPv4's total length includes the minimum 20-byte IP header, whereas
    // IPv6's payload length starts after its fixed header. UDP uses 8 bytes.
    let protocol_limit = match remote {
        IpAddress::Ipv4(_) => u16::MAX as usize - 20 - 8,
        IpAddress::Ipv6(_) => u16::MAX as usize - 8,
    };
    protocol_limit.min(UDP_TX_BUF_LEN)
}

#[cfg(test)]
mod tests {
    use core::net::{IpAddr, Ipv4Addr, SocketAddr};

    use smoltcp::{
        iface::{Config, Interface, PollResult},
        phy::{Loopback, Medium},
        time::Instant,
        wire::{HardwareAddress, IpCidr, Ipv4Address},
    };

    use super::*;
    use crate::{RecvOptions, SendOptions};

    /// Payload size of one sequenced datagram used by the queueing tests.
    const PAYLOAD_LEN: usize = 500;
    /// Datagrams sent to each receiver before it starts reading.
    const BATCH: usize = 600;
    /// Linux-doubled effective capacities for the requested buffer sizes.
    const SMALL_REQ: usize = 8 * 1024;
    const BIG_REQ: usize = 128 * 1024;
    const SMALL_CAPACITY: usize = 16 * 1024;
    const BIG_CAPACITY: usize = 256 * 1024;

    /// A smoltcp in-memory NIC used to drive the real UDP receive path.
    struct InMemoryNetwork {
        interface: Interface,
        device: Loopback,
    }

    impl InMemoryNetwork {
        fn new() -> Self {
            let mut device = Loopback::new(Medium::Ip);
            let mut interface = Interface::new(
                Config::new(HardwareAddress::Ip),
                &mut device,
                Instant::from_millis(0),
            );
            interface.update_ip_addrs(|addresses| {
                addresses
                    .push(IpCidr::new(
                        IpAddress::Ipv4(Ipv4Address::new(127, 0, 0, 1)),
                        8,
                    ))
                    .unwrap();
            });
            Self { interface, device }
        }

        /// Polls the in-memory NIC until it is idle, pumping UDP queues after
        /// every poll exactly like `Service::poll` does.
        fn poll(&mut self) {
            let mut sockets = SOCKET_SET.inner.lock();
            for _ in 0..BATCH * 8 {
                let result =
                    self.interface
                        .poll(Instant::from_millis(0), &mut self.device, &mut sockets);
                pump_rx_queues(&mut sockets);
                if result == PollResult::None {
                    return;
                }
            }
            panic!("in-memory network did not become idle");
        }
    }

    fn loopback_endpoint(port: u16) -> IpEndpoint {
        IpEndpoint {
            addr: IpAddress::Ipv4(Ipv4Address::new(127, 0, 0, 1)),
            port,
        }
    }

    /// Binds without the control plane so the test needs no global route state.
    fn bind(socket: &UdpSocket, port: u16) {
        let endpoint = loopback_endpoint(port);
        socket.with_smol_socket(|smol| {
            smol.bind(IpListenEndpoint {
                addr: Some(endpoint.addr),
                port,
            })
            .unwrap();
        });
        *socket.local_addr.lock() = Some(endpoint);
        SOCKET_SET
            .udp_bind(socket.handle, endpoint.addr, port, false, false)
            .unwrap();
    }

    fn receiver(port: u16, request: usize) -> UdpSocket {
        let socket = UdpSocket::new();
        socket
            .set_option(SetSocketOption::ReceiveBuffer(&request))
            .unwrap();
        bind(&socket, port);
        socket
    }

    fn sender(port: u16) -> UdpSocket {
        let socket = UdpSocket::new();
        bind(&socket, port);
        socket
    }

    fn payload(seq: usize) -> Vec<u8> {
        let mut payload = vec![0u8; PAYLOAD_LEN];
        payload[..4].copy_from_slice(&(seq as u32).to_be_bytes());
        payload
    }

    fn sequence(payload: &[u8]) -> usize {
        u32::from_be_bytes(payload[..4].try_into().unwrap()) as usize
    }

    fn send_to(network: &mut InMemoryNetwork, sender: &UdpSocket, port: u16, seq: usize) {
        loop {
            let mut options = SendOptions {
                to: Some(SocketAddrEx::Ip(SocketAddr::new(
                    IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
                    port,
                ))),
                ..SendOptions::default()
            };
            let payload = payload(seq);
            match sender.try_send(&payload[..], &mut options) {
                Ok(len) => {
                    assert_eq!(len, PAYLOAD_LEN);
                    return;
                }
                Err(NetError::WouldBlock) => network.poll(),
                Err(error) => panic!("send failed: {error:?}"),
            }
        }
    }

    fn read_all(socket: &UdpSocket) -> Vec<Vec<u8>> {
        let mut received = Vec::new();
        let mut buffer = vec![0u8; 65_536];
        loop {
            match socket.try_recv(&mut buffer[..], &mut RecvOptions::default()) {
                Ok(len) => received.push(buffer[..len].to_vec()),
                Err(NetError::WouldBlock) => return received,
                Err(error) => panic!("receive failed: {error:?}"),
            }
        }
    }

    fn assert_sequenced(datagrams: &[Vec<u8>]) {
        for (expected, datagram) in datagrams.iter().enumerate() {
            assert_eq!(datagram.len(), PAYLOAD_LEN);
            assert_eq!(sequence(datagram), expected, "datagram order changed");
            assert!(
                datagram[4..].iter().all(|byte| *byte == 0),
                "datagram payload changed"
            );
        }
    }

    #[test]
    fn udp_receive_buffer_readback_matches_linux_rule() {
        let small = UdpSocket::new();
        let big = UdpSocket::new();
        let mut readback = 0usize;

        small
            .set_option(SetSocketOption::ReceiveBuffer(&SMALL_REQ))
            .unwrap();
        small
            .get_option(GetSocketOption::ReceiveBuffer(&mut readback))
            .unwrap();
        assert_eq!(readback, SMALL_CAPACITY);

        big.set_option(SetSocketOption::ReceiveBuffer(&BIG_REQ))
            .unwrap();
        big.get_option(GetSocketOption::ReceiveBuffer(&mut readback))
            .unwrap();
        assert_eq!(readback, BIG_CAPACITY);

        // Adjusting one socket must not disturb the other socket's setting.
        small
            .set_option(SetSocketOption::ReceiveBuffer(&(4 * 1024)))
            .unwrap();
        big.get_option(GetSocketOption::ReceiveBuffer(&mut readback))
            .unwrap();
        assert_eq!(readback, BIG_CAPACITY);
        small
            .get_option(GetSocketOption::ReceiveBuffer(&mut readback))
            .unwrap();
        assert_eq!(readback, 8 * 1024);

        // Linux floors tiny requests at SOCK_MIN_RCVBUF instead of the
        // doubled request (2048 + sizeof(struct sk_buff) = 2304 on 64-bit).
        small
            .set_option(SetSocketOption::ReceiveBuffer(&0))
            .unwrap();
        small
            .get_option(GetSocketOption::ReceiveBuffer(&mut readback))
            .unwrap();
        assert_eq!(readback, UDP_RCVBUF_MIN);
    }

    #[test]
    fn udp_receive_buffer_limits_queued_payload_per_socket() {
        let mut network = InMemoryNetwork::new();
        let small = receiver(46_101, SMALL_REQ);
        let big = receiver(46_102, BIG_REQ);
        let tx = sender(46_103);

        // Send the same sequenced batch to both receivers without reading.
        for seq in 0..BATCH {
            send_to(&mut network, &tx, 46_101, seq);
            send_to(&mut network, &tx, 46_102, seq);
        }
        network.poll();

        let small_payloads = read_all(&small);
        let big_payloads = read_all(&big);

        // The small socket admits exactly its doubled request and drops the
        // rest; the big socket admits more datagrams and more payload bytes
        // than the old fixed 64 KiB staging buffer could ever hold.
        assert_eq!(small_payloads.len(), SMALL_CAPACITY / PAYLOAD_LEN);
        assert_eq!(
            small_payloads.iter().map(Vec::len).sum::<usize>(),
            (SMALL_CAPACITY / PAYLOAD_LEN) * PAYLOAD_LEN
        );
        assert_eq!(big_payloads.len(), BIG_CAPACITY / PAYLOAD_LEN);
        let big_bytes = big_payloads.iter().map(Vec::len).sum::<usize>();
        assert_eq!(big_bytes, (BIG_CAPACITY / PAYLOAD_LEN) * PAYLOAD_LEN);
        assert!(
            big_payloads.len() > small_payloads.len(),
            "the larger SO_RCVBUF must queue more datagrams"
        );
        assert!(
            big_bytes > UDP_RX_BUF_LEN,
            "the larger SO_RCVBUF must queue more than the old 64 KiB limit"
        );

        // Both sockets still deliver the surviving prefix in send order.
        assert_sequenced(&small_payloads);
        assert_sequenced(&big_payloads);
    }

    #[test]
    fn udp_receive_buffer_shrink_preserves_admitted_datagrams() {
        let mut network = InMemoryNetwork::new();
        let socket = receiver(46_111, BIG_REQ);
        let tx = sender(46_112);
        let mut readback = 0usize;

        socket
            .get_option(GetSocketOption::ReceiveBuffer(&mut readback))
            .unwrap();
        assert_eq!(readback, BIG_CAPACITY);

        for seq in 0..BATCH {
            send_to(&mut network, &tx, 46_111, seq);
        }
        network.poll();

        // Shrink only after the batch has been queued. Datagrams admitted
        // under the big capacity must stay readable, in order and unmodified.
        socket
            .set_option(SetSocketOption::ReceiveBuffer(&SMALL_REQ))
            .unwrap();
        socket
            .get_option(GetSocketOption::ReceiveBuffer(&mut readback))
            .unwrap();
        assert_eq!(readback, SMALL_CAPACITY);

        let queued = read_all(&socket);
        assert_eq!(queued.len(), BIG_CAPACITY / PAYLOAD_LEN);
        let queued_bytes = queued.iter().map(Vec::len).sum::<usize>();
        assert_eq!(queued_bytes, (BIG_CAPACITY / PAYLOAD_LEN) * PAYLOAD_LEN);
        assert!(
            queued_bytes > SMALL_CAPACITY,
            "queued payload must exceed the shrunken capacity"
        );
        assert_sequenced(&queued);
        assert!(read_all(&socket).is_empty(), "queue must be fully drained");

        // After draining, the same batch must only fill the small capacity.
        for seq in 0..BATCH {
            send_to(&mut network, &tx, 46_111, seq);
        }
        network.poll();

        let refilled = read_all(&socket);
        assert_eq!(refilled.len(), SMALL_CAPACITY / PAYLOAD_LEN);
        assert_eq!(
            refilled.iter().map(Vec::len).sum::<usize>(),
            (SMALL_CAPACITY / PAYLOAD_LEN) * PAYLOAD_LEN
        );
        assert_sequenced(&refilled);
    }
}
