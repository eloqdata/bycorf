/*
 * Copyright (C) 2026 EloqData Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "bycorf/io/dpdk_backend.h"

#include <arpa/inet.h>
#include <poll.h>
#include <rte_eal.h>
#include <rte_errno.h>
#include <rte_ethdev.h>
#include <rte_lcore.h>
#include <rte_malloc.h>
#include <rte_mbuf.h>
#include <rte_prefetch.h>
#include <rte_ring.h>
#include <sys/random.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <bitset>
#include <cerrno>
#include <chrono>
#include <climits>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <limits>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "bycorf/io/dpdk_environment.h"
#include "bycorf/net/socket_ops.h"
#include "bycorf/runtime/worker.h"
#include "dpdk_memory_budget.h"
#include "dpdk_socket_table.h"
#include "freebsd/abi.h"
#include "freebsd_errno.h"

namespace bycorf {
namespace {
using BsdSocket = struct ::socket;
constexpr unsigned kBurst = 32;
constexpr unsigned kQueueSize = 8192;
constexpr unsigned kMaxWorkers = BYCORF_DPDK_MAX_WORKERS;
static_assert(kMaxWorkers > 0 && kMaxWorkers < RTE_MAX_LCORE);
constexpr int kFirstHandle = 0x40000000;
// Bit 30 distinguishes BSD handles from kernel fds; the remaining positive
// bits partition the namespace by owner. Fixed 24-bit slots overflowed signed
// handles at worker 64. Keep allocation inside each worker's slot range.
constexpr unsigned kHandleBits = 30 - std::bit_width(kMaxWorkers - 1);
constexpr unsigned kHandleMask = (1U << kHandleBits) - 1;
constexpr std::size_t kMaxFrame = 1518;
constexpr unsigned kClientPortFirst = 32768;
constexpr unsigned kClientPortLast = 60999;
constexpr unsigned kListenerPortOwner = ~0u;
// rte_ring_create reserves pointer-sized slots; the element API below stores
// their address representation as the uint64_t type used by DPDK's copy code.
static_assert(sizeof(void*) == sizeof(std::uint64_t));

std::uint64_t ClockNs(clockid_t clock) {
  timespec time{};
  clock_gettime(clock, &time);
  return std::uint64_t(time.tv_sec) * 1'000'000'000 + time.tv_nsec;
}
std::uint64_t NowNs() { return ClockNs(CLOCK_MONOTONIC); }
std::uint64_t WallNs() { return ClockNs(CLOCK_REALTIME); }
void* Allocate(std::size_t bytes, std::size_t alignment) {
  void* pointer = nullptr;
  return posix_memalign(&pointer, alignment, bytes) ? nullptr : pointer;
}
void Random(void* buffer, std::size_t length) {
  auto* bytes = static_cast<unsigned char*>(buffer);
  while (length) {
    const ssize_t n = getrandom(bytes, length, 0);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) std::abort();
    bytes += n;
    length -= n;
  }
}
void Log(const char* bytes, std::size_t size) {
  std::fwrite(bytes, 1, size, stderr);
}
const bycorf_bsd_host kHost{Allocate, std::free, NowNs,     WallNs,
                            Random,   Log,       std::abort};

struct alignas(64) Lane {
  rte_ring* rx = nullptr;
  rte_ring* tx = nullptr;
  std::atomic<bool> parked{false};
  int ring_fd = -1;
  int rx_notification_fd = -1;
};
struct Fabric {
  std::mutex mutex;
  std::condition_variable attached;
  bool prepared = false, stopped = false, bsd_ready = false;
  absl::Status failure;
  unsigned workers = 0, queues = 0;
  std::atomic<unsigned> ready{0};
  std::array<Lane, kMaxWorkers> lanes;
  std::uint16_t port = RTE_MAX_ETHPORTS;
  rte_mempool* pool = nullptr;
  bycorf_bsd_interface interface{};
  bool adaptive = false, tap = false, mlx5 = false, rss_owner = false;
  bool netvsc = false;
  std::string driver;
  // Populated before workers start, immutable throughout their lifetime.
  absl::flat_hash_map<std::uint16_t, std::vector<unsigned>> listener_workers;
  // Configured all-worker listeners cannot be allocated as client ports.
  // Mark them once so RSS can bypass the placement map on physical RX.
  std::bitset<65536> rss_listeners;
  // A source port retains its owner through TIME_WAIT and is reused only by
  // that worker. Unused ephemeral ports still follow ordinary listener routing.
  // Zero = unused; worker + 1 = client stripe; UINT_MAX = listening port.
  std::array<std::atomic<unsigned>, 65536> port_owners{};
} fabric;

std::uint16_t Read16(const unsigned char* p) {
  return (std::uint16_t(p[0]) << 8) | p[1];
}
// Hash steering assigns every segment to the same software owner. RSS steering
// instead trusts the receiving queue: its mapping must stay fixed while any TCP
// connection is live, because each worker owns an independent TCP stack.
// Fragmented IP and VLAN frames are intentionally outside this MTU-1500 test
// profile: guessing transport ports in a noninitial fragment would misroute it.
int Destination(const unsigned char* frame, std::size_t length,
                unsigned rx_owner) {
  if (length < 14) return -1;
  const auto type = Read16(frame + 12);
  if (type == 0x0806) return -2;  // ARP updates every worker's neighbour cache.
  if (type != 0x0800 || length < 34 || (frame[14] >> 4) != 4) return -1;
  const unsigned ihl = (frame[14] & 15) * 4;
  if (ihl < 20 || length < 14 + ihl || (Read16(frame + 20) & 0x3fff)) return -1;
  if (frame[23] == 1) return -2;  // ICMP errors can concern any local TCP flow.
  if (frame[23] != 6 || length < 14 + ihl + 20) return -1;
  const unsigned destination_port = Read16(frame + 16 + ihl);
  if (fabric.rss_listeners[destination_port]) return static_cast<int>(rx_owner);
  const auto& placements = std::as_const(fabric.listener_workers);
  const auto placement = placements.find(destination_port);
  if (placement == placements.end()) {
    const unsigned owner =
        fabric.port_owners[destination_port].load(std::memory_order_acquire);
    if (owner != 0 && owner != kListenerPortOwner)
      return static_cast<int>(owner - 1);
  }
  if (fabric.rss_owner && (placement == placements.end() ||
                           placement->second.size() == fabric.workers))
    return static_cast<int>(rx_owner);
  std::uint32_t hash = 2166136261u;
  for (unsigned i = 26; i < 34; ++i) hash = (hash ^ frame[i]) * 16777619u;
  for (unsigned i = 14 + ihl; i < 18 + ihl; ++i)
    hash = (hash ^ frame[i]) * 16777619u;
  hash ^= hash >> 16;
  if (placement != placements.end()) {
    return placement->second[hash % placement->second.size()];
  }
  return static_cast<int>(hash % fabric.workers);
}

void FreeRing(rte_ring*& ring) {
  if (!ring) return;
  std::uint64_t address;
  while (!rte_ring_dequeue_elem(ring, &address, sizeof(address)))
    rte_pktmbuf_free(reinterpret_cast<rte_mbuf*>(address));
  rte_ring_free(ring);
  ring = nullptr;
}
void StopPort() {
  if (fabric.port != RTE_MAX_ETHPORTS) {
    rte_eth_dev_stop(fabric.port);
    rte_eth_dev_close(fabric.port);
    fabric.port = RTE_MAX_ETHPORTS;
  }
  for (auto& lane : fabric.lanes) {
    FreeRing(lane.rx);
    FreeRing(lane.tx);
  }
  if (fabric.pool) {
    rte_mempool_free(fabric.pool);
    fabric.pool = nullptr;
  }
}
int DisableRxInterrupt(unsigned queue) {
  const int rc = rte_eth_dev_rx_intr_disable(fabric.port, queue);
  // mlx5 uses disable to consume a one-shot CQ event. A timer/mailbox wake,
  // or the startup capability probe, can precede that event; EAGAIN means
  // there was nothing to acknowledge, not that interrupts are unsupported.
  return fabric.mlx5 && rc == -EAGAIN ? 0 : rc;
}
absl::Status DeviceError(const char* operation, int rc) {
  return absl::FailedPreconditionError(std::string(operation) + ": " +
                                       rte_strerror(rc < 0 ? -rc : rc));
}
absl::Status AdaptiveError(const char* operation, int rc) {
  const auto status = DeviceError(operation, rc);
  return absl::FailedPreconditionError(
      std::string(status.message()) +
      "; adaptive mode requires RX notification support; "
      "set BYCORF_DPDK_MODE=poll explicitly to use polling");
}
}  // namespace

class DpdkBackend::Impl {
 public:
  explicit Impl(DpdkBackend& parent) : backend(parent) {}
  DpdkBackend& backend;
  Worker* worker = nullptr;
  unsigned id = 0;
  bool initialized = false, polling = false;
  std::size_t buffer_size = 4096;
  bool track_idle_time = false;
  unsigned next_client_port = 0;
  detail::DpdkSocketTable sockets;
  using SocketPin = detail::DpdkSocketTable::Pin;
  struct Request {
    SocketPin socket;
    IoCompletion* tag;
    std::span<const std::byte> bytes;
    const msghdr* message = nullptr;
  };
  struct Completion {
    IoCompletion* tag;
    int result;
    unsigned flags;
    SocketPin socket;
  };
  struct ConnectionRequest {
    Connection* connection;
    SocketPin socket;
  };
  std::vector<Request> accepts, sends, connects;
  std::vector<ConnectionRequest> reads, disconnects;
  std::vector<Completion> completions;
  std::uint64_t rx = 0, tx = 0, forwarded_rx = 0, forwarded_tx = 0, drops = 0;
  std::uint64_t waits = 0, arms = 0, notifications = 0;
  bool rx_can_wait = false;
  bool wait_prepared = false, rx_interrupt_enabled = false;

  struct Notification : IoCompletion {
    Impl* owner = nullptr;
    int fd = -1;
    bool armed = false;
    void Complete(Worker&, int result, unsigned) override {
      armed = false;
      if (result < 0) {
        if (result == -ECANCELED && owner->worker->stop_requested()) return;
        owner->rx_can_wait = false;
        std::fprintf(stderr, "DPDK worker %u: %s\n", owner->id,
                     AdaptiveError("RX notification completion", result)
                         .ToString()
                         .c_str());
        return;
      }
      ++owner->notifications;
      // TAP exposes packets, and mlx5 exposes an RDMA event channel whose
      // records must be consumed by the PMD's interrupt-disable callback.
      // Only ordinary hardware eventfds accept a uint64_t acknowledgement.
      if (!fabric.tap && !fabric.mlx5) {
        // Output-only counter: read writes it, and RX queues supply packet
        // readiness independently of its value. No initialization is needed.
        std::uint64_t value;
        // Best-effort drain; an unacknowledged counter causes another wake.
        [[maybe_unused]] const auto acknowledged =
            ::read(fd, &value, sizeof(value));
      }
    }
  } notification;

  BsdSocket* Find(int handle) { return sockets.Find(handle); }
  int Own(BsdSocket* so) {
    const int handle = sockets.Insert(so);
    if (handle < 0) {
      bycorf_bsd_close(so);
      errno = EMFILE;
    }
    return handle;
  }
  void QueueCompletion(IoCompletion* tag, int result,
                       unsigned flags = kCompletionNone,
                       SocketPin socket = {}) {
    // A callback may close a socket and create another one. Retain its old
    // number through callback delivery, not merely removal from a pending list.
    completions.push_back({tag, result, flags, std::move(socket)});
  }
  void Wake(unsigned target) {
    Lane& lane = fabric.lanes[target];
    // Publication precedes this exchange. PrepareWait marks parked before
    // rechecking its rings, so work either prevents the wait or has a MSG_RING
    // wake queued.
    if (target != id && lane.parked.exchange(false, std::memory_order_acq_rel))
      backend.kernel_.WakeRemote(lane.ring_fd);
  }
  bool Enqueue(rte_ring* ring, rte_mbuf* packet, unsigned target) {
    // DPDK's inline ring copy accesses eight-byte elements as uint64_t. Passing
    // a pointer object/array through its void** API violates C++ strict
    // aliasing and lets optimized builds consume uninitialized packet pointers.
    // Store integer addresses at this boundary; ownership still moves only on
    // success.
    std::uint64_t address = reinterpret_cast<std::uintptr_t>(packet);
    if (rte_ring_enqueue_elem(ring, &address, sizeof(address))) {
      ++drops;
      rte_pktmbuf_free(packet);
      return false;
    }
    Wake(target);
    return true;
  }
  void Input(rte_mbuf* packet) {
    std::array<unsigned char, kMaxFrame> scratch;
    const std::size_t length = rte_pktmbuf_pkt_len(packet);
    const void* bytes =
        length <= scratch.size()
            ? rte_pktmbuf_read(packet, 0, length, scratch.data())
            : nullptr;
    if (bytes) {
      if (packet->port == RTE_MBUF_PORT_INVALID)
        bycorf_bsd_local_input(bytes, length);
      else
        bycorf_bsd_input(bytes, length);
      ++rx;
    } else
      ++drops;
    rte_pktmbuf_free(packet);
  }
  void Route(rte_mbuf* packet) {
    // This entry is only used for physical RX. Stamp its origin ourselves so
    // even a PMD leaving port unset cannot bypass BSD source validation.
    packet->port = fabric.port;
    std::array<unsigned char, kMaxFrame> scratch;
    const std::size_t length = rte_pktmbuf_pkt_len(packet);
    const auto* bytes = static_cast<const unsigned char*>(
        length <= scratch.size()
            ? rte_pktmbuf_read(packet, 0, length, scratch.data())
            : nullptr);
    const int target = bytes ? Destination(bytes, length, id) : -1;
    if (target == -2) {
      for (unsigned i = 0; i < fabric.workers; ++i) {
        if (i == id) continue;
        auto* copy = rte_pktmbuf_clone(packet, fabric.pool);
        if (copy) {
          Enqueue(fabric.lanes[i].rx, copy, i);
          ++forwarded_rx;
        } else
          ++drops;
      }
      Input(packet);
    } else if (target == static_cast<int>(id))
      Input(packet);
    else if (target >= 0) {
      Enqueue(fabric.lanes[target].rx, packet, target);
      ++forwarded_rx;
    } else {
      ++drops;
      rte_pktmbuf_free(packet);
    }
  }
  static int Transmit(void* context, const bycorf_bsd_packet* source) {
    auto& self = *static_cast<Impl*>(context);
    const std::size_t length = source->length;
    if (length > kMaxFrame) {
      ++self.drops;
      return 40;
    }  // BSD EMSGSIZE.
    rte_mbuf* packet = rte_pktmbuf_alloc(fabric.pool);
    if (!packet) {
      ++self.drops;
      return 55;
    }  // BSD ENOBUFS.
    void* output = rte_pktmbuf_append(packet, length);
    if (!output) {
      rte_pktmbuf_free(packet);
      ++self.drops;
      return 55;
    }
    source->copy(source->context, output);
    const auto* bytes = static_cast<const unsigned char*>(output);
    // All VNETs learn broadcast control traffic, but only worker 0 responds to
    // ARP requests or echo requests for the shared address. ARP requests made
    // by any worker remain necessary to resolve its outgoing neighbour cache.
    if (self.id && ((length >= 42 && Read16(bytes + 12) == 0x0806 &&
                     Read16(bytes + 20) == 2) ||
                    (length >= 35 && Read16(bytes + 12) == 0x0800 &&
                     bytes[23] == 1 && bytes[34] == 0))) {
      rte_pktmbuf_free(packet);
      return 0;
    }
    if (length >= 34 && Read16(bytes + 12) == 0x0800 &&
        std::memcmp(bytes + 30, &fabric.interface.address, 4) == 0) {
      // Loopback is still native BSD TCP. Defer even same-worker delivery:
      // synchronous input would re-enter TCP while output holds PCB locks.
      // Listener placement and client-port ownership select the peer VNET;
      // a physical NIC/switch is never asked to hairpin this packet.
      const int local = Destination(bytes, length, self.id);
      if (local < 0) {
        rte_pktmbuf_free(packet);
        ++self.drops;
        return 22;  // BSD EINVAL: unsupported local packet.
      }
      if (static_cast<unsigned>(local) != self.id) ++self.forwarded_rx;
      packet->port = RTE_MBUF_PORT_INVALID;  // Trusted locally generated frame.
      return self.Enqueue(fabric.lanes[local].rx, packet, local) ? 0 : 55;
    }
    const unsigned target = self.id % fabric.queues;
    if (target != self.id) ++self.forwarded_tx;
    return self.Enqueue(fabric.lanes[target].tx, packet, target) ? 0 : 55;
  }
  bool FlushTx() {
    if (id >= fabric.queues) return false;
    std::uint64_t items[kBurst];
    const unsigned n = rte_ring_dequeue_burst_elem(
        fabric.lanes[id].tx, items, sizeof(items[0]), kBurst, nullptr);
    if (!n) return false;
    rte_mbuf* packets[kBurst];
    for (unsigned i = 0; i < n; ++i)
      packets[i] = reinterpret_cast<rte_mbuf*>(items[i]);
    const unsigned sent = rte_eth_tx_burst(fabric.port, id, packets, n);
    tx += sent;
    // TX pressure is bounded. Unaccepted packets remain application-owned;
    // dropping and freeing them lets native TCP retransmit without a leak or
    // an unbounded retry queue that could prevent shutdown.
    for (unsigned i = sent; i < n; ++i) {
      rte_pktmbuf_free(packets[i]);
      ++drops;
    }
    return true;
  }
  bool Packets() {
    if (fabric.ready.load(std::memory_order_acquire) != fabric.workers)
      return false;
    bool work = false;
    if (id < fabric.queues) {
      rte_mbuf* packets[kBurst];
      const unsigned n = rte_eth_rx_burst(fabric.port, id, packets, kBurst);
      // Each route decision needs the Ethernet/IP/TCP headers. Start
      // fetching the rest of the burst before entering the first TCP stack.
      for (unsigned i = 1; i < n; ++i)
        rte_prefetch0(rte_pktmbuf_mtod(packets[i], const void*));
      for (unsigned i = 0; i < n; ++i) Route(packets[i]);
      work |= n != 0;
    }
    std::uint64_t items[kBurst];
    const unsigned n = rte_ring_dequeue_burst_elem(
        fabric.lanes[id].rx, items, sizeof(items[0]), kBurst, nullptr);
    for (unsigned i = 0; i < n; ++i)
      Input(reinterpret_cast<rte_mbuf*>(items[i]));
    work |= n != 0;
    bycorf_bsd_poll();
    return FlushTx() || work;
  }
  void FinishRead(Connection* connection) {
    connection->recv_armed_ = false;
    --connection->inflight_ops_;
    if (connection->read_waiter_) {
      auto waiter = std::exchange(connection->read_waiter_, {});
      connection->read_inflight_ = false;
      worker->Enqueue(waiter);
    }
  }
  bool SocketCompletions() {
    bool work = false;
    for (std::size_t i = 0; i < connects.size();) {
      auto request = connects[i];
      BsdSocket* so = request.socket.get();
      const int error =
          so ? BsdError(bycorf_bsd_connect_status(so)) : ECANCELED;
      if (error == EAGAIN) {
        ++i;
        continue;
      }
      connects.erase(connects.begin() + i);
      QueueCompletion(request.tag, -error, kCompletionNone,
                      std::move(request.socket));
      work = true;
    }
    for (std::size_t i = 0; i < accepts.size();) {
      auto request = accepts[i];
      BsdSocket* listener = request.socket.get();
      BsdSocket* accepted = nullptr;
      const int error =
          listener ? BsdError(bycorf_bsd_accept(listener, &accepted)) : EBADF;
      if (error == EAGAIN) {
        ++i;
        continue;
      }
      if (!error) {
        const int handle = Own(accepted);
        QueueCompletion(request.tag, handle < 0 ? -errno : handle,
                        kCompletionMore, std::move(request.socket));
        ++i;
      } else {
        accepts.erase(accepts.begin() + i);
        QueueCompletion(request.tag, -error, kCompletionNone,
                        std::move(request.socket));
      }
      work = true;
    }
    // Complete a burst in submission order and compact blocked requests once.
    // Erasing each ready entry shifts every later socket pin on every send or
    // read. Only queued callbacks need their own pin after compaction.
    std::erase_if(sends, [&](const Request& request) {
      BsdSocket* so = request.socket.get();
      std::size_t sent = 0;
      int error = so ? 0 : EBADF;
      if (so && request.message) {
        // With TCP_NODELAY, separate sends can turn each piece of a small
        // reply into its own packet. Give TCP the gathered prefix together.
        error = BsdError(bycorf_bsd_sendv(so, request.message->msg_iov,
                                          request.message->msg_iovlen, &sent));
      } else if (so) {
        error = BsdError(bycorf_bsd_send(
            so, request.bytes.data(),
            std::min<std::size_t>(request.bytes.size(), INT_MAX), &sent));
      }
      if (error == EAGAIN && !sent) return false;
      QueueCompletion(request.tag, sent ? static_cast<int>(sent) : -error,
                      kCompletionNone, request.socket);
      work = true;
      return true;
    });
    std::erase_if(reads, [&](const ConnectionRequest& request) {
      Connection* c = request.connection;
      BsdSocket* so = request.socket.get();
      std::size_t got = 0;
      const int error =
          so && !c->closing_
              ? BsdError(bycorf_bsd_receive(so, c->read_buffer_.data(),
                                            c->read_buffer_.size(), &got))
              : ECANCELED;
      if (error == EAGAIN) return false;
      if (got) {
        c->received_buffers_.push_back({0, static_cast<std::uint32_t>(got), 0});
        if (track_idle_time) c->last_active_ms_ = NowNs() / 1'000'000;
      } else if (!error)
        c->recv_eof_ = true;
      else if (error != ECANCELED)
        c->last_error_ = absl::UnavailableError(std::string("FreeBSD recv: ") +
                                                std::strerror(error));
      FinishRead(c);
      work = true;
      return true;
    });
    for (std::size_t i = 0; i < disconnects.size();) {
      const auto request = disconnects[i];
      Connection* c = request.connection;
      BsdSocket* so = request.socket.get();
      const bool cancel =
          c->peer_disconnect_poll_cancel_requested_ || c->closing_ || !so;
      if (!cancel && !bycorf_bsd_disconnected(so)) {
        ++i;
        continue;
      }
      disconnects.erase(disconnects.begin() + i);
      c->peer_disconnect_poll_armed_ = false;
      c->peer_disconnect_poll_cancel_requested_ = false;
      --c->inflight_ops_;
      if (!cancel && c->peer_disconnect_callback_)
        c->peer_disconnect_callback_(c->peer_disconnect_context_);
      work = true;
    }
    // Callbacks may submit or cancel another operation. Finish iteration over
    // all pending containers first; new completions are delivered next round.
    std::vector<Completion> batch;
    batch.swap(completions);
    work |= !batch.empty();
    for (const auto& item : batch)
      item.tag->Complete(*worker, item.result, item.flags);
    // Reuse the storage unless callbacks have queued the next batch.
    if (completions.empty()) {
      batch.clear();
      completions.swap(batch);
    }
    return work;
  }
};

thread_local DpdkBackend::Impl* DpdkBackend::current_ = nullptr;

DpdkBackend::DpdkBackend(IoUringBackend& kernel)
    : kernel_(kernel), impl_(std::make_unique<Impl>(*this)) {}
DpdkBackend::~DpdkBackend() { Shutdown(); }

absl::Status DpdkBackend::ConfigureListenerWorkers(
    std::uint16_t port, std::span<const unsigned> workers) {
  std::lock_guard lock(fabric.mutex);
  if (fabric.prepared || workers.empty()) {
    return absl::FailedPreconditionError(
        "configure DPDK listeners before startup");
  }
  std::vector<unsigned> placement(workers.begin(), workers.end());
  const auto [it, inserted] = fabric.listener_workers.emplace(port, placement);
  if (!inserted && it->second != placement) {
    return absl::InvalidArgumentError("DPDK port has conflicting worker sets");
  }
  return absl::OkStatus();
}

absl::Status DpdkBackend::PrepareRuntime(unsigned workers) {
  std::lock_guard lock(fabric.mutex);
  for (const auto& [port, ids] : fabric.listener_workers) {
    for (unsigned id : ids) {
      if (id >= workers)
        return absl::InvalidArgumentError("invalid DPDK listener worker");
    }
  }
  if (fabric.prepared)
    return absl::FailedPreconditionError(
        "DPDK prototype supports one Runtime per process");
  if (!workers || workers > kMaxWorkers)
    return absl::InvalidArgumentError("DPDK build supports 1.." +
                                      std::to_string(kMaxWorkers) + " workers");
  if (workers > bycorf_bsd_max_workers())
    return absl::FailedPreconditionError(
        "FreeBSD worker capacity does not match the DPDK backend; rebuild");
  auto status = EnsureDpdkEnvironment();
  if (!status.ok()) return status;
  // Main/control and other registered threads consume slots too. Check before
  // configuring the port; registration still detects a concurrent claimant.
  unsigned occupied = 0;
  rte_lcore_iterate(
      [](unsigned, void* count) {
        ++*static_cast<unsigned*>(count);
        return 0;
      },
      &occupied);
  const unsigned available = RTE_MAX_LCORE - occupied;
  if (workers > available)
    return absl::ResourceExhaustedError(
        "DPDK needs " + std::to_string(workers) + " worker lcore slots, but " +
        std::to_string(available) +
        " remain; increase build capacity or "
        "release other EAL registrations");
  fabric.workers = workers;
  const char* mode = std::getenv("BYCORF_DPDK_MODE");
  if (mode && std::strcmp(mode, "poll") && std::strcmp(mode, "adaptive"))
    return absl::InvalidArgumentError(
        "BYCORF_DPDK_MODE must be poll or adaptive");
  fabric.adaptive = mode && std::string_view(mode) == "adaptive";
  const char* steering = std::getenv("BYCORF_DPDK_RX_STEERING");
  if (steering && std::strcmp(steering, "hash") && std::strcmp(steering, "rss"))
    return absl::InvalidArgumentError(
        "BYCORF_DPDK_RX_STEERING must be hash or rss");
  fabric.rss_owner = steering && std::string_view(steering) == "rss";
  fabric.rss_listeners.reset();
  if (fabric.rss_owner) {
    for (const auto& [port, placement] : fabric.listener_workers)
      if (placement.size() == workers) fabric.rss_listeners.set(port);
  }
  const char* address = std::getenv("BYCORF_DPDK_IP");
  const char* netmask = std::getenv("BYCORF_DPDK_NETMASK");
  const char* gateway = std::getenv("BYCORF_DPDK_GATEWAY");
  if (inet_pton(AF_INET, address ? address : "198.18.0.2",
                &fabric.interface.address) != 1 ||
      inet_pton(AF_INET, netmask ? netmask : "255.255.255.0",
                &fabric.interface.netmask) != 1 ||
      (gateway && inet_pton(AF_INET, gateway, &fabric.interface.gateway) != 1))
    return absl::InvalidArgumentError("invalid DPDK IPv4 configuration");
  if (rte_eth_dev_count_avail() != 1)
    return absl::FailedPreconditionError(
        "DPDK prototype requires exactly one allowlisted physical or virtual "
        "port");
  // Use the same unowned-port view as count_avail(). A netvsc port owns its
  // accelerated VF, which may have a lower port ID; configuring that child
  // directly bypasses the parent PMD's fallback and device lifecycle.
  fabric.port = static_cast<std::uint16_t>(
      rte_eth_find_next_owned_by(0, RTE_ETH_DEV_NO_OWNER));
  rte_eth_dev_info info{};
  int rc = rte_eth_dev_info_get(fabric.port, &info);
  if (rc) return DeviceError("ethdev info", rc);
  fabric.tap =
      info.driver_name && std::string_view(info.driver_name) == "net_tap";
  const std::string_view driver = info.driver_name ? info.driver_name : "";
  fabric.driver = driver;
  fabric.netvsc = driver == "net_netvsc";
  fabric.mlx5 = driver == "mlx5_pci" || driver == "mlx5_auxiliary" ||
                driver == "net_mlx5";
  unsigned requested = workers;
  if (const char* queues = std::getenv("BYCORF_DPDK_QUEUES")) {
    char* end = nullptr;
    const unsigned long value = std::strtoul(queues, &end, 10);
    if (!*queues || *end || !value || value > workers)
      return absl::InvalidArgumentError(
          "BYCORF_DPDK_QUEUES must be between 1 and the worker count");
    requested = value;
  }
  fabric.queues = std::min(
      {requested, unsigned(info.max_rx_queues), unsigned(info.max_tx_queues)});
  if (!fabric.queues)
    return absl::FailedPreconditionError("port has no usable RX/TX queue pair");
  rte_eth_conf config{};
  config.intr_conf.rxq = fabric.adaptive;
  const auto rss = info.flow_type_rss_offloads & RTE_ETH_RSS_NONFRAG_IPV4_TCP;
  // Do not silently collapse connections onto a subset of workers. RSS mode
  // removes software redistribution and needs a stable TCP-aware queue owner.
  // A single worker needs no hashing; multi-worker PMDs must provide TCP RSS.
  if (fabric.rss_owner && (fabric.queues != workers || (workers > 1 && !rss)))
    return absl::FailedPreconditionError(
        "RSS steering requires one RX/TX pair per worker and IPv4 TCP RSS");
  if (fabric.queues > 1 && rss) {
    config.rxmode.mq_mode = RTE_ETH_MQ_RX_RSS;
    config.rx_adv_conf.rss_conf.rss_hf = rss;
  }
  rc =
      rte_eth_dev_configure(fabric.port, fabric.queues, fabric.queues, &config);
  if (rc) {
    StopPort();
    return fabric.adaptive ? AdaptiveError("ethdev configure RX interrupts", rc)
                           : DeviceError("ethdev configure", rc);
  }
  std::uint16_t rx_desc = 512, tx_desc = 512;
  rc = rte_eth_dev_adjust_nb_rx_tx_desc(fabric.port, &rx_desc, &tx_desc);
  if (rc) {
    StopPort();
    return DeviceError("ethdev descriptor counts", rc);
  }
  // Preserve the small-runtime pool size; larger queue sets must also fit
  // posted descriptors and worker-local caches, with a burst left to forward.
  constexpr unsigned kCacheSize = 256;
  const unsigned needed = fabric.queues * (unsigned(rx_desc) + tx_desc) +
                          workers * (kCacheSize + kBurst) + kBurst;
  const unsigned packets = std::max(65535U, std::bit_ceil(needed + 1) - 1);
  fabric.pool =
      rte_pktmbuf_pool_create("bycorf_packets", packets, kCacheSize, 0,
                              RTE_MBUF_DEFAULT_BUF_SIZE, SOCKET_ID_ANY);
  if (!fabric.pool) {
    StopPort();
    return DeviceError("packet pool", rte_errno);
  }
  for (unsigned i = 0; i < workers; ++i) {
    fabric.lanes[i].rx =
        rte_ring_create(("bycorf_rx_" + std::to_string(i)).c_str(), kQueueSize,
                        SOCKET_ID_ANY, RING_F_SC_DEQ);
    // Physical output maps worker id to id % queues. With a dedicated
    // queue pair only its owner can produce TX. Local delivery and control
    // fan-out still share the multi-producer RX rings.
    const unsigned tx_flags =
        RING_F_SC_DEQ | (fabric.queues == workers ? RING_F_SP_ENQ : 0);
    fabric.lanes[i].tx =
        rte_ring_create(("bycorf_tx_" + std::to_string(i)).c_str(), kQueueSize,
                        SOCKET_ID_ANY, tx_flags);
    if (!fabric.lanes[i].rx || !fabric.lanes[i].tx) {
      StopPort();
      return DeviceError("forwarding rings", rte_errno);
    }
  }
  for (unsigned q = 0; q < fabric.queues; ++q) {
    rc = rte_eth_rx_queue_setup(fabric.port, q, rx_desc, SOCKET_ID_ANY, nullptr,
                                fabric.pool);
    if (!rc)
      rc = rte_eth_tx_queue_setup(fabric.port, q, tx_desc, SOCKET_ID_ANY,
                                  nullptr);
    if (rc) {
      StopPort();
      return DeviceError("ethdev queues", rc);
    }
  }
  rte_ether_addr mac{};
  rc = rte_eth_macaddr_get(fabric.port, &mac);
  std::uint16_t mtu = 0;
  if (!rc) rc = rte_eth_dev_get_mtu(fabric.port, &mtu);
  // A fixed-MTU virtual PMD (net_ring) need not implement mtu_set. Accept its
  // existing value when it already matches the stack's frame-size contract.
  if (!rc && mtu != 1500) rc = rte_eth_dev_set_mtu(fabric.port, 1500);
  if (!rc) rc = rte_eth_dev_start(fabric.port);
  if (rc) {
    StopPort();
    return DeviceError("ethdev start", rc);
  }
  // Validate every hardware queue before any worker or service starts. Some
  // PMDs accept intr_conf.rxq but provide no usable notification descriptor.
  if (fabric.adaptive) {
    for (unsigned q = 0; q < fabric.queues; ++q) {
      const int fd = rte_eth_dev_rx_intr_ctl_q_get_fd(fabric.port, q);
      rc = fd < 0 ? -ENOTSUP : 0;
      if (!rc && !fabric.tap) {
        rc = rte_eth_dev_rx_intr_enable(fabric.port, q);
        if (!rc) rc = DisableRxInterrupt(q);
      }
      if (rc) {
        const std::string operation =
            "RX queue " + std::to_string(q) + " interrupt validation";
        const auto status = AdaptiveError(operation.c_str(), rc);
        StopPort();
        return status;
      }
      fabric.lanes[q].rx_notification_fd = fd;
    }
  }
  std::memcpy(fabric.interface.mac, mac.addr_bytes, 6);
  fabric.interface.mtu = 1500;
  fabric.prepared = true;
  std::fprintf(
      stderr,
      "DPDK %s: %u workers, %u RX/TX pairs, %s, IPv4 %s, RX steering %s\n",
      info.driver_name, workers, fabric.queues,
      fabric.adaptive ? "adaptive" : "poll", address ? address : "198.18.0.2",
      fabric.rss_owner ? "rss" : "hash");
  return absl::OkStatus();
}

absl::Status DpdkBackend::CheckMemoryBudget() {
  if (!DpdkNetworkEnabled()) return absl::OkStatus();
  // Fabric's topology is immutable after preparation. The caller owns the
  // startup readiness barrier; no cross-worker blocking mutex is needed here.
  if (!fabric.prepared || fabric.stopped || !fabric.pool)
    return absl::FailedPreconditionError("DPDK network has not been prepared");
  const auto budget = detail::EstimateDpdkMemoryBudget(
      fabric.workers, fabric.queues, fabric.pool->nb_mem_chunks, fabric.netvsc,
      fabric.mlx5);
  std::fprintf(
      stderr,
      "DPDK memory budget driver=%s workers=%u queues=%u pool_chunks=%u "
      "spdk=%d hugepages=%d required_per_heap_bytes=%llu vmbus_bytes=%llu "
      "rndis_bytes=%llu mlx5_cache_bytes=%llu allocator_margin_bytes=%llu "
      "largest_required_block_bytes=%llu\n",
      fabric.driver.c_str(), fabric.workers, fabric.queues,
      fabric.pool->nb_mem_chunks, SpdkStorageEnabled(), rte_eal_has_hugepages(),
      (unsigned long long)budget.total_bytes(),
      (unsigned long long)budget.vmbus_bytes,
      (unsigned long long)budget.rndis_bytes,
      (unsigned long long)budget.mlx5_cache_bytes,
      (unsigned long long)budget.margin_bytes,
      (unsigned long long)budget.largest_allocation_bytes);
  const char* configured = std::getenv("BYCORF_DPDK_MEMORY_MB");
  std::fprintf(stderr, "DPDK memory configuration BYCORF_DPDK_MEMORY_MB=%s\n",
               configured ? configured : "unset (EAL configuration)");
  const auto host = detail::DescribeHostHugepages();
  std::fwrite(host.data(), 1, host.size(), stderr);
  std::vector<detail::DpdkHeapStats> heaps;
  for (unsigned i = 0; i < rte_socket_count(); ++i) {
    const int numa = rte_socket_id_by_idx(i);
    rte_malloc_socket_stats stats{};
    if (numa < 0 || rte_malloc_get_socket_stats(numa, &stats) != 0) {
      std::fprintf(stderr, "DPDK memory statistics failed numa=%d\n", numa);
      return absl::UnavailableError(
          "DPDK memory budget cannot read EAL heap statistics");
    }
    std::fprintf(
        stderr,
        "DPDK memory numa=%d heap_total_bytes=%zu heap_allocated_bytes=%zu "
        "heap_free_bytes=%zu largest_free_block_bytes=%zu\n",
        numa, stats.heap_totalsz_bytes, stats.heap_allocsz_bytes,
        stats.heap_freesz_bytes, stats.greatest_free_size);
    heaps.push_back({numa, stats.heap_totalsz_bytes, stats.heap_allocsz_bytes,
                     stats.heap_freesz_bytes, stats.greatest_free_size});
  }
  const auto status = detail::ValidateDpdkMemoryBudget(budget, heaps);
  std::fprintf(stderr, "DPDK memory budget %s\n",
               status.ok() ? "passed" : status.ToString().c_str());
  return status;
}

void DpdkBackend::StopRuntime() {
  std::lock_guard lock(fabric.mutex);
  if (!fabric.prepared || fabric.stopped) return;
  StopPort();
  fabric.stopped = true;
}
void DpdkBackend::AbortStartup(const absl::Status& reason) {
  if (reason.ok()) return;
  std::lock_guard lock(fabric.mutex);
  if (fabric.failure.ok()) fabric.failure = reason;
  fabric.attached.notify_all();
}
absl::Status DpdkBackend::Init(const IoBackendOptions& options,
                               Worker* worker) {
  if (impl_->initialized) return absl::OkStatus();
  if (!fabric.prepared || fabric.stopped)
    return absl::FailedPreconditionError(
        "DPDK Runtime must prepare before worker initialization");
  impl_->worker = worker;
  impl_->id = worker->id();
  impl_->buffer_size = options.recv_buffer_size_;
  impl_->track_idle_time = options.idle_timeout_ms_ > 0;
  // Embed the owner in the handle so an accidental transfer cannot alias an
  // unrelated socket that happens to occupy the same slot on another worker.
  impl_->sockets.Configure(kFirstHandle | (impl_->id << kHandleBits),
                           kHandleMask);
  current_ = impl_.get();
  if (rte_thread_register()) {
    auto status = DeviceError("register worker with EAL", rte_errno);
    AbortStartup(status);
    current_ = nullptr;
    return status;
  }
  std::unique_lock lock(fabric.mutex);
  const unsigned id = impl_->id;
  int error = 0;
  if (id == 0 && fabric.failure.ok()) {
    error = bycorf_bsd_initialize(&kHost, fabric.workers);
    fabric.bsd_ready = error == 0;
    if (error)
      fabric.failure = DeviceError("FreeBSD initialization", BsdError(error));
    fabric.attached.notify_all();
  } else if (id != 0) {
    fabric.attached.wait(
        lock, [] { return fabric.bsd_ready || !fabric.failure.ok(); });
    if (fabric.failure.ok()) error = bycorf_bsd_attach_worker(id);
  }
  if (!error && fabric.failure.ok()) {
    auto config = fabric.interface;
    config.transmit = Impl::Transmit;
    config.context = impl_.get();
    error = bycorf_bsd_attach_interface(&config);
  }
  if (error)
    fabric.failure = DeviceError("FreeBSD worker setup", BsdError(error));
  if (!fabric.failure.ok()) {
    fabric.attached.notify_all();
    rte_thread_unregister();
    current_ = nullptr;
    return fabric.failure;
  }
  fabric.lanes[id].ring_fd = kernel_.WakeHandle();
  impl_->notification.owner = impl_.get();
  impl_->rx_can_wait = true;
  if (fabric.adaptive && id < fabric.queues)
    impl_->notification.fd = fabric.lanes[id].rx_notification_fd;
  impl_->initialized = true;
  fabric.ready.fetch_add(1, std::memory_order_release);
  return absl::OkStatus();
}

void DpdkBackend::Shutdown() {
  if (!impl_ || !impl_->initialized) return;
  if (current_ != impl_.get())
    std::abort();  // Runtime tears down on the owning thread.
  fabric.lanes[impl_->id].parked.store(false, std::memory_order_release);
  impl_->sockets.CloseAll([](BsdSocket* so) { bycorf_bsd_close(so); });
  impl_->SocketCompletions();
  impl_->FlushTx();
  std::fprintf(
      stderr,
      "DPDK worker %u: rx=%llu tx=%llu forward_rx=%llu forward_tx=%llu "
      "drops=%llu waits=%llu arms=%llu notifications=%llu\n",
      impl_->id, (unsigned long long)impl_->rx, (unsigned long long)impl_->tx,
      (unsigned long long)impl_->forwarded_rx,
      (unsigned long long)impl_->forwarded_tx, (unsigned long long)impl_->drops,
      (unsigned long long)impl_->waits, (unsigned long long)impl_->arms,
      (unsigned long long)impl_->notifications);
  rte_thread_unregister();
  current_ = nullptr;
  impl_->initialized = false;
}
bool DpdkBackend::Poll() {
  if (!impl_->initialized || impl_->polling) return false;
  impl_->polling = true;
  const bool packets = impl_->Packets();
  const bool sockets = impl_->SocketCompletions();
  impl_->polling = false;
  return packets || sockets;
}
void DpdkBackend::Flush() {
  if (impl_->initialized) impl_->FlushTx();
}
absl::StatusOr<bool> DpdkBackend::PrepareWait() {
  if (!fabric.adaptive ||
      fabric.ready.load(std::memory_order_acquire) != fabric.workers)
    return false;
  if (!impl_->rx_can_wait)
    return absl::InternalError("DPDK RX notification is unavailable");
  const unsigned id = impl_->id;
  // RMW pairs with the producer's post-publication exchange. If the producer
  // ran first, acquire observes its queue publication; otherwise it observes
  // parked and sends MSG_RING. A release store alone does not order the
  // following queue loads against the producer on every supported CPU.
  fabric.lanes[id].parked.exchange(true, std::memory_order_acq_rel);
  impl_->wait_prepared = true;
  if (id < fabric.queues) {
    if (!fabric.tap) {
      const int rc = rte_eth_dev_rx_intr_enable(fabric.port, id);
      if (rc) return AdaptiveError("enable RX interrupt", rc);
      impl_->rx_interrupt_enabled = true;
    }
    ++impl_->arms;
    if (!impl_->notification.armed) {
      const auto status = kernel_.SubmitPoll(impl_->notification.fd, POLLIN,
                                             &impl_->notification);
      if (!status.ok())
        return absl::Status(
            status.code(),
            "DPDK RX notification registration: " +
                std::string(status.message()) +
                "; set BYCORF_DPDK_MODE=poll explicitly to use polling");
      impl_->notification.armed = true;
    }
  }
  return true;
}

bool DpdkBackend::CanWait() const {
  const Lane& lane = fabric.lanes[impl_->id];
  return impl_->wait_prepared && impl_->rx_can_wait &&
         rte_ring_empty(lane.rx) && rte_ring_empty(lane.tx) &&
         impl_->completions.empty();
}

int DpdkBackend::WaitTimeout(int timeout_ms) const {
  const auto now = NowNs(), deadline = bycorf_bsd_deadline_ns();
  if (deadline != UINT64_MAX) {
    const auto delay =
        deadline <= now
            ? 0
            : std::min<std::uint64_t>((deadline - now) / 1'000'000, INT_MAX);
    timeout_ms = timeout_ms < 0 ? static_cast<int>(delay)
                                : std::min(timeout_ms, static_cast<int>(delay));
  }
  return timeout_ms;
}

absl::Status DpdkBackend::FinishWait(bool waited) {
  if (waited) ++impl_->waits;
  if (impl_->wait_prepared) {
    fabric.lanes[impl_->id].parked.store(false, std::memory_order_release);
    impl_->wait_prepared = false;
  }
  if (impl_->rx_interrupt_enabled) {
    impl_->rx_interrupt_enabled = false;
    const int rc = DisableRxInterrupt(impl_->id);
    if (rc) return AdaptiveError("disable RX interrupt", rc);
  }
  if (!impl_->rx_can_wait)
    return absl::InternalError("DPDK RX notification is unavailable");
  return absl::OkStatus();
}

absl::Status DpdkBackend::SubmitSend(const RegisteredFile& file,
                                     std::span<const std::byte> bytes,
                                     IoCompletion* tag) {
  if (!detail::IsDpdkSocket(file.fd_))
    return kernel_.SubmitSend(file, bytes, tag);
  if (!tag) return absl::InvalidArgumentError("send completion is null");
  auto socket = impl_->sockets.Acquire(file.fd_);
  if (!socket)
    return absl::FailedPreconditionError("send on closed DPDK socket");
  impl_->sends.push_back({std::move(socket), tag, bytes});
  return absl::OkStatus();
}
absl::Status DpdkBackend::SubmitConnect(int fd, const sockaddr* address,
                                        socklen_t length, IoCompletion* tag) {
  if (!detail::IsDpdkSocket(fd))
    return kernel_.SubmitConnect(fd, address, length, tag);
  auto socket = impl_->sockets.Acquire(fd);
  auto* so = socket.get();
  if (!so || !tag || !address || address->sa_family != AF_INET ||
      length < sizeof(sockaddr_in)) {
    return absl::InvalidArgumentError("invalid DPDK connect request");
  }
  const auto* ipv4 = reinterpret_cast<const sockaddr_in*>(address);
  const int error = BsdError(
      bycorf_bsd_connect(so, ipv4->sin_addr.s_addr, ntohs(ipv4->sin_port)));
  if (error && error != EINPROGRESS) {
    impl_->QueueCompletion(tag, -error, kCompletionNone, std::move(socket));
  } else {
    impl_->connects.push_back({std::move(socket), tag, {}});
  }
  return absl::OkStatus();
}
absl::Status DpdkBackend::SubmitSendMsg(const RegisteredFile& file,
                                        const msghdr* message,
                                        IoCompletion* tag) {
  if (!detail::IsDpdkSocket(file.fd_))
    return kernel_.SubmitSendMsg(file, message, tag);
  if (!tag || !message || message->msg_control || message->msg_name)
    return absl::InvalidArgumentError("unsupported DPDK sendmsg request");
  auto socket = impl_->sockets.Acquire(file.fd_);
  if (!socket)
    return absl::FailedPreconditionError("sendmsg on closed DPDK socket");
  impl_->sends.push_back({std::move(socket), tag, {}, message});
  return absl::OkStatus();
}
absl::Status DpdkBackend::SubmitAcceptMultishot(int fd, IoCompletion* tag) {
  if (!detail::IsDpdkSocket(fd)) return kernel_.SubmitAcceptMultishot(fd, tag);
  auto socket = impl_->sockets.Acquire(fd);
  if (!tag || !socket)
    return absl::InvalidArgumentError("invalid DPDK accept request");
  impl_->accepts.push_back({std::move(socket), tag, {}});
  return absl::OkStatus();
}
absl::Status DpdkBackend::SubmitCancel(IoCompletion* target) {
  for (auto* requests : {&impl_->accepts, &impl_->sends, &impl_->connects}) {
    for (auto at = requests->begin(); at != requests->end(); ++at) {
      if (at->tag != target) continue;
      auto socket = std::move(at->socket);
      requests->erase(at);
      impl_->QueueCompletion(target, -ECANCELED, kCompletionNone,
                             std::move(socket));
      return absl::OkStatus();
    }
  }
  return kernel_.SubmitCancel(target);
}
absl::Status DpdkBackend::StartRecvMultishot(Connection* c) {
  if (!c || !detail::IsDpdkSocket(c->file_.fd_))
    return kernel_.StartRecvMultishot(c);
  if (c->recv_armed_ || c->closed_ || c->closing_ || c->recv_paused_ ||
      !c->received_buffers_.empty())
    return absl::OkStatus();
  auto socket = impl_->sockets.Acquire(c->file_.fd_);
  if (!socket)
    return absl::FailedPreconditionError("recv on closed DPDK socket");
  c->recv_mode_ = RecvMode::kOneShot;
  if (c->read_buffer_.empty()) c->read_buffer_.resize(impl_->buffer_size);
  c->recv_armed_ = true;
  ++c->inflight_ops_;
  impl_->reads.push_back({c, std::move(socket)});
  return absl::OkStatus();
}
absl::Status DpdkBackend::SubmitCancelRecv(Connection* c, IoCompletion* tag) {
  const auto at =
      std::find_if(impl_->reads.begin(), impl_->reads.end(),
                   [c](const auto& r) { return r.connection == c; });
  if (at == impl_->reads.end()) return kernel_.SubmitCancelRecv(c, tag);
  auto socket = std::move(at->socket);
  impl_->reads.erase(at);
  impl_->FinishRead(c);
  if (tag != nullptr)
    impl_->QueueCompletion(tag, 0, kCompletionNone, std::move(socket));
  return absl::OkStatus();
}
absl::Status DpdkBackend::StartPeerDisconnectPoll(Connection* c) {
  if (!c || !detail::IsDpdkSocket(c->file_.fd_))
    return kernel_.StartPeerDisconnectPoll(c);
  if (c->peer_disconnect_poll_armed_ || c->closed_ || c->closing_)
    return absl::OkStatus();
  auto socket = impl_->sockets.Acquire(c->file_.fd_);
  if (!socket)
    return absl::FailedPreconditionError("poll on closed DPDK socket");
  c->peer_disconnect_poll_armed_ = true;
  ++c->inflight_ops_;
  impl_->disconnects.push_back({c, std::move(socket)});
  return absl::OkStatus();
}
absl::Status DpdkBackend::CancelPeerDisconnectPoll(Connection* c) {
  if (std::none_of(impl_->disconnects.begin(), impl_->disconnects.end(),
                   [c](const auto& r) { return r.connection == c; }))
    return kernel_.CancelPeerDisconnectPoll(c);
  c->peer_disconnect_poll_cancel_requested_ = true;
  return absl::OkStatus();
}
std::span<const std::byte> DpdkBackend::ViewRecvBuffer(
    const Connection* c, std::uint16_t id, std::size_t offset,
    std::size_t length) const {
  return kernel_.ViewRecvBuffer(c, id, offset, length);
}
void DpdkBackend::ReleaseRecvBuffer(Connection* c, std::uint16_t id) {
  kernel_.ReleaseRecvBuffer(c, id);
}

int DpdkBackend::Listen(const sockaddr* address, socklen_t length,
                        int backlog) {
  if (!current_ || !address || address->sa_family != AF_INET ||
      length < sizeof(sockaddr_in)) {
    errno = EAFNOSUPPORT;
    return -1;
  }
  const auto* ipv4 = reinterpret_cast<const sockaddr_in*>(address);
  const unsigned port = ntohs(ipv4->sin_port);
  unsigned previous = 0;
  if (!fabric.port_owners[port].compare_exchange_strong(
          previous, kListenerPortOwner, std::memory_order_acq_rel) &&
      previous != kListenerPortOwner) {
    errno = EADDRINUSE;
    return -1;
  }
  BsdSocket* listener = nullptr;
  const int error = BsdError(bycorf_bsd_listen(
      ipv4->sin_addr.s_addr, ntohs(ipv4->sin_port), backlog, &listener));
  if (error) {
    errno = error;
    return -1;
  }
  return current_->Own(listener);
}
int DpdkBackend::OpenClient(int family) {
  if (!current_ || family != AF_INET) {
    errno = EAFNOSUPPORT;
    return -1;
  }
  const unsigned ports =
      (kClientPortLast - kClientPortFirst - current_->id) / fabric.workers + 1;
  for (unsigned tried = 0; tried < ports; ++tried) {
    const unsigned port =
        kClientPortFirst + current_->id +
        (current_->next_client_port++ % ports) * fabric.workers;
    if (fabric.listener_workers.contains(port)) continue;
    unsigned previous = 0;
    if (!fabric.port_owners[port].compare_exchange_strong(
            previous, current_->id + 1, std::memory_order_acq_rel) &&
        previous != current_->id + 1)
      continue;
    BsdSocket* so = nullptr;
    const int error =
        BsdError(bycorf_bsd_open_client(fabric.interface.address, port, &so));
    if (!error) return current_->Own(so);
    if (error != EADDRINUSE) {
      errno = error;
      return -1;
    }
  }
  errno = EADDRINUSE;
  return -1;
}
int DpdkBackend::Close(int handle) noexcept {
  if (!current_) {
    errno = EBADF;
    return -1;
  }
  BsdSocket* so = current_->sockets.Close(handle);
  if (!so) {
    errno = EBADF;
    return -1;
  }
  const int error = BsdError(bycorf_bsd_close(so));
  if (error) {
    errno = error;
    return -1;
  }
  return 0;
}
bool DpdkBackend::IsReceiveIdle(int handle) noexcept {
  BsdSocket* so = current_ ? current_->Find(handle) : nullptr;
  return so && bycorf_bsd_receive_idle(so);
}
int DpdkBackend::PeerName(int handle, sockaddr* address,
                          socklen_t* length) noexcept {
  if (!current_ || !address || !length || *length < sizeof(sockaddr_in)) {
    errno = EINVAL;
    return -1;
  }
  BsdSocket* so = current_->Find(handle);
  if (!so) {
    errno = EBADF;
    return -1;
  }
  sockaddr_in value{};
  value.sin_family = AF_INET;
  std::uint16_t port;
  const int error =
      BsdError(bycorf_bsd_peer(so, &value.sin_addr.s_addr, &port));
  if (error) {
    errno = error;
    return -1;
  }
  value.sin_port = htons(port);
  std::memcpy(address, &value, sizeof(value));
  *length = sizeof(value);
  return 0;
}
}  // namespace bycorf
