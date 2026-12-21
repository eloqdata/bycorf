<!--
Copyright (C) 2026 EloqData Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Networking

`Server` hosts services on the runtime. `TcpService` binds listeners, admits
connections, and starts session coroutines. `TcpStream` exposes asynchronous
byte-stream reads and writes; protocols such as an application's RESP parser
operate above this boundary. The HTTP service and OpenSSL TLS adaptation also
consume the stream abstraction. Plaintext protocols can visit a received byte
range synchronously on the owner worker. The transport retains the buffer
through that call and recycles it on return. Protocols own any input they
retain across suspension.

A connection allows one pending reader and one pending writer. Closure stops
new operations and retires the connection only after buffers, completions, and
coroutine references drain. Socket operations must execute in the owning
worker. Sessions that can suspend on non-socket work explicitly borrow
connection storage before spawning and release it after their final users
unwind. These holds delay storage reclamation, not transport closure, and must
drain before the owning worker is destroyed. TCP service shutdown posts
listener-close work through each worker's foreign executor for both backends.
The owner cancels unsubmitted kernel operations or enters its native TCP state
before releasing the listener; foreign threads never modify submission queues.

Outbound numeric connects own their socket until connect and deadline completions
have both retired. `ConnectTcpCancellable` additionally accepts a caller-owned,
one-attempt cancellation object on the same worker. Cancelling requests retirement;
callers still join the connecting coroutine before releasing its cancellation
object or worker. Cancellation after return cannot affect the resulting stream.

The HTTP service accepts either a contiguous owned response or an ordered body
of borrowed immutable pieces and owned text. Handlers keep borrowed storage
alive through response completion; owned offsets remain valid when scratch grows.
The service sends bounded vectored batches, handles partial writes through
`TcpStream`, and returns per-worker scratch to its bounded pool only after sends
retire. Failed handlers discard their partial body before emitting an error.

## Kernel TCP

Linux owns the TCP state and NIC receive processing. An accepted Linux socket
may be assigned to another worker before its session starts. The service uses
round-robin assignment within the service's selected worker set, then retains
that worker for the session. io_uring
completions make received byte ranges available to the stream.
Connection closure cancels an armed receive by its operation identity before
closing the descriptor. A receive may otherwise retain the kernel socket after
`close`, delaying peer EOF and session replacement. Cancellation preserves a
duplicated live socket during worker handoff; it does not shut down that shared
socket. An exclusive stream owner can use `Abort` to shut down both directions
and wake a backpressured send before joining outstanding I/O. TLS application
reads can deliver peer data while another coroutine is sending on the same
worker. TLS control records produced by a read still use the ordered output
path. Session storage borrows remain independent of transport retirement.

## DPDK and native FreeBSD TCP

The backend selected at process startup configures one Ethernet port and a bounded number of
RX/TX queue pairs, capped by both device capabilities and the worker count.
The first queue-count workers each own one queue pair. All workers own
independent FreeBSD VNETs, listening on the configured shared IPv4 address.

Build-time worker capacity is shared by the backend and private FreeBSD state.
The DPDK environment provides registration slots for those workers plus its
initializer; startup checks both build capacity and remaining EAL slots before
configuring the port. This capacity is independent of physical queue count.
The [runbook](../dpdk-prototype.md#worker-capacity) describes builds and limits.

Port selection uses DPDK's application-available (unowned) port view. A parent
PMD such as netvsc can own an accelerated VF beneath that single visible port;
the parent controls child queues, datapath selection, fallback, and shutdown.
Bycorf does not independently configure or close that owned child port.

After application startup allocations, `DpdkBackend::CheckMemoryBudget` checks
the remaining shared EAL heap capacity before the application publishes
readiness. Its fixed-topology allowance covers netvsc event-buffer growth,
concurrent RNDIS scratch, mlx5 lookup-cache growth, and allocator headroom.
Each populated NUMA heap must independently satisfy the byte and largest-block
requirements; host free hugepages are diagnostic and do not count as acquired
capacity. An insufficient or unavailable heap snapshot fails admission. The
check does not reserve memory or authorize later device or pool expansion.

With default `hash` steering, a receive owner hashes the TCP tuple before
entering the stack. If another worker owns the flow, the receive owner publishes
the packet to that worker's bounded software ring. The connection owner runs
native Ethernet/ARP/IPv4/TCP processing, accepts the socket, parses application
requests, and produces replies. Its outgoing packets enter the software TX
ring of a queue owner.
Only that owner calls the device's TX burst API. Queue scarcity therefore does
not reduce the number of workers that can own TCP connections.

TCP service worker sets are registered by listening port before runtime
startup and remain immutable. Incoming connections are steered only to the
workers hosting that service. `ConnectTcp` also uses the selected DPDK backend:
native outgoing IPv4 sockets bind disjoint per-worker stripes of ports
32768–60999, skipping configured listeners. An atomic port-ownership table
routes replies to the initiating VNET, retains ownership through TIME_WAIT,
and prevents a listener from reusing a client port within the runtime lifetime.
Connect completions, refusal and cancellation use the same worker-owned
completion contract as kernel connects; IPv6 is rejected rather than sent
through a different network backend.

Connections to the configured local IPv4 address also remain in native TCP.
Each VNET has an active local host route with software checksums and the
configured MTU. Its loopback output crosses the copied Ethernet-frame boundary
and enters the destination worker's software RX ring, using the same listener
placement and client-port ownership rules as remote traffic. Even same-worker
delivery is deferred until output releases TCP locks. Local packets never
require NIC or switch hairpin support and do not enter a kernel socket.
The host marks this internal delivery explicitly; NIC and TAP packets retain
FreeBSD's physical-interface source-address validation.

Optional `rss` steering keeps ordinary TCP packets on the receiving queue's
worker. Service subsets and outgoing-client replies still use explicit software
ownership to reach the correct VNET. It requires one queue pair per worker and
IPv4 TCP RSS support for multiple workers. The PMD's RSS mapping must remain
stable for the process lifetime so every segment reaches its existing VNET;
live RSS remapping and socket migration are unsupported. Control traffic still
fans out to every VNET, and outgoing packets retain the owner-local TX ring.

ARP and ICMP control traffic reach every VNET so their neighbor and connection
state can update. A single worker emits shared-address ARP and echo replies.
TCP state, callouts, and BSD deferred tasks stay with their socket's worker;
application key routing never changes this ownership.

The private build verifies pinned upstream source digests and applies narrow
host overlays. Both TCP ACK processing paths retire the initial-sequence guard
while sequence comparisons remain unambiguous, so long-lived streams cannot
revive that guard after crossing half of the 32-bit sequence space. Ordinary ACK
bounds checks remain active; `tests/freebsd_tcp_sequence_check.cpp` covers this
invariant through the real stack and an in-process Ethernet peer.

BSD sockets use private worker-encoded handles rather than Linux file
descriptors. Handle slots are reusable within their owning worker. Closing a
socket immediately invalidates its transport; pending operations and queued
completions retain the old slot through callback delivery before it can be
assigned to another socket. Thus handle capacity bounds simultaneously live
or draining sockets, not cumulative connection churn. Bycorf's close and
peer-address helpers dispatch these handles to the stack. Applications that
directly pass stream handles to Linux syscalls or
transfer a live socket to another worker need explicit adaptation. Accepted
and outgoing IPv4 TCP use BSD; Unix sockets retain the kernel path. IPv6 DPDK
listeners and clients are unsupported.

For vectored TCP writes the DPDK backend submits a bounded prefix to BSD in
one socket call. BSD advances private copies of the descriptors, leaving the
caller's vectors intact. Completion counts bytes, so `WriteAllV` can retry
the remaining suffix even when a write ends inside a vector.

The prototype copies MTU-sized frames between DPDK and BSD and copies received
bytes into per-connection buffers. On output, the host synchronously copies a
borrowed BSD packet into host-owned storage before the stack releases its mbuf;
DPDK uses its final packet buffer as that destination. Only host-owned packets
cross worker queues. It uses software checksums. Software queues
are bounded: overflow and partial device TX free unaccepted packets, leaving
native TCP responsible for retransmission. This is a functional integration
boundary, not a zero-copy or tuned packet allocator.

## DPDK notifications

DPDK participates in the [worker sleep protocol](runtime.md#sleep-and-wakeups).
Explicit poll mode vetoes sleep without arming interrupts. Adaptive preparation
marks the software lane parked and, for a queue owner, enables RX interrupts
and registers the notification descriptor with the shared io_uring. Packet
publication either appears in the RX/TX queue recheck or sends MSG_RING to the
parked destination. The FreeBSD timer deadline bounds the worker's wait.
Cleanup clears the lane's parked state and disables any interrupt enabled by
that attempt, including on early exit or partial preparation failure.

A TAP virtual device provides a readable packet descriptor instead of a
physical interrupt eventfd. The notification code preserves that distinction:
reading an eventfd acknowledgement from TAP would consume a packet. The mlx5
PMD instead owns acknowledgement of its RDMA event channel; an empty channel
after a timer or mailbox wake does not indicate lost interrupt support. If the
PMD cannot provide the required notification capability on every RX queue,
adaptive startup fails before services start. Configuration, notification
registration, and interrupt-arm failures never silently select polling; the
error identifies an explicit `BYCORF_DPDK_MODE=poll` override. Notification
completion and interrupt-cleanup failures use the runtime's worker-failure
shutdown path. The TAP PMD uses Linux realtime signals for its internal RX
trigger in both modes. Virtual-device tests cover the notification protocol, but do not
validate physical NIC interrupt behavior or predict kernel-bypass throughput.

Sources: `include/bycorf/net/connection.h`, `src/net/tcp_service.cpp`, `src/net/tcp_listener.cpp`,
`src/net/tcp_stream.cpp`, `src/net/socket_ops.cpp`, `src/io/dpdk_backend.cpp`,
`src/io/dpdk_socket_table.h`,
`src/io/dpdk_memory_budget.cpp`, `src/io/freebsd/abi.h`, `src/io/freebsd/`.
