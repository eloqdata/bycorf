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

#ifndef BYCORF_NET_CONNECTION_H_
#define BYCORF_NET_CONNECTION_H_

#include <coroutine>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <memory>
#include <vector>

#include "absl/cleanup/cleanup.h"
#include "absl/status/statusor.h"
#include "bycorf/base/inline_ring_queue.h"

namespace bycorf {

class Worker;
class TlsState;

enum class ConnectionState : std::uint8_t {
  kActive,
  kClosing,
  kDraining,
  kRetired,
};

enum class CloseMode : std::uint8_t {
  kLocalClose,
  kPeerClosed,
  kLocalError,
  kIdleTimeout,
  kWorkerShutdown,
};

enum class RecvMode : std::uint8_t {
  kMultishot,
  kOneShot,
};

struct RegisteredFile {
  int fd_ = -1;
  std::uint32_t fixed_index_ = 0;
  bool is_fixed_ = false;
};

// In RecvMode::kMultishot, names the connection's own read_buffer_ instead of a
// shared ring buffer. A ring has at most 32768 entries, so none has this ID.
inline constexpr std::uint16_t kConnectionBufferId = 0xffff;

struct ReceivedBuffer {
  std::uint16_t buffer_id_ = 0;
  std::uint32_t size_ = 0;
  std::uint32_t offset_ = 0;
};

struct Connection {
  using PeerDisconnectCallback = void (*)(void*) noexcept;

  // Keep read-suspension writes together: read_waiter_ and read_inflight_
  // moved from offsets 176/51 to 8/52 in the audited GCC 13 x86-64 layout.
  // With 64-byte-aligned allocations, these writes touch one cache line
  // instead of two. This alignment depends on the allocator, not alignof;
  // recheck actual addresses and generated stores when changing the layout.
  // Normal receive completion still writes queue bookkeeping on another line,
  // so this does not establish fewer lines for the whole receive/GET path.
  // Smaller sizeof or fewer touched lines alone does not establish a speedup:
  // require correctness and paired throughput/tail-latency regression tests.
  Worker* worker_ = nullptr;
  std::coroutine_handle<> read_waiter_{};
  absl::Status last_error_ = absl::OkStatus();
  // Zero when idle expiry is disabled. Only successful receives refresh it.
  std::int64_t last_active_ms_ = 0;
  RegisteredFile file_;
  std::uint32_t inflight_ops_ = 0;
  ConnectionState state_ = ConnectionState::kActive;
  RecvMode recv_mode_ = RecvMode::kMultishot;
  bool closing_ = false;
  bool closed_ = true;
  bool read_inflight_ = false;
  bool write_inflight_ = false;
  // Live connection handoff pauses recv before the fd is duplicated onto a
  // different worker.  In particular, an armed multishot recv must not keep
  // consuming bytes from the shared socket after the handoff.
  bool recv_paused_ = false;
  bool recv_armed_ = false;
  // Buffer source of the armed receive, and whether the shared ring ran empty
  // under this connection. Both apply to RecvMode::kMultishot only.
  bool recv_from_ring_ = false;
  bool recv_ring_exhausted_ = false;
  bool needs_recv_rearm_ =
      false;  // re-arm deferred out of the completion handler
  bool recv_eof_ = false;
  bool retired_ = false;
  bool peer_disconnect_poll_armed_ = false;
  bool peer_disconnect_poll_cancel_requested_ = false;

  std::vector<std::byte> read_buffer_;
  // Session coroutines borrow their Connection storage for their whole
  // lifetime: BeginClose/RetireConnection still close the fd and wake waiters
  // immediately, but ReclaimConnections skips storage while it is borrowed, so
  // a session that resumes after an external close can never dereference
  // reclaimed memory. Borrow and release run on the owning worker thread (or
  // before the first await that could observe retirement).
  std::uint32_t storage_borrows_ = 0;
  // Owner-worker FIFO of receive descriptors, not the network bytes themselves.
  // Callers own recycling backend buffers, including before clear(). References
  // must not survive push/pop or moving the queue.
  // The inline descriptor and mutable counters occupy the first 32 bytes. In
  // the audited x86 layout the queue starts at Connection+96, so these fit one
  // cache line when the Connection is 64-byte aligned. The heap owner shares
  // storage with the inline descriptor. Recheck allocator addresses and
  // throughput/tails after layout changes.
  InlineRingQueue<ReceivedBuffer, 1> received_buffers_;

  std::uint64_t id_ = 0;
  std::uint64_t generation_ = 0;
  PeerDisconnectCallback peer_disconnect_callback_ = nullptr;
  void* peer_disconnect_context_ = nullptr;
  std::shared_ptr<TlsState> tls_state_;
  void* protocol_context_ = nullptr;
};

// Keep an already-live Connection's storage valid across coroutine suspension.
// Call on its owning worker before spawning/suspending the borrower, and pair
// every borrow with ReleaseConnectionStorage on that same worker. This does not
// keep the transport open or extend the lifetime of the worker itself. Null
// pointers and counter overflow fail-stop rather than permit premature reclaim.
inline void BorrowConnectionStorage(Connection* connection) noexcept {
  if (connection == nullptr || connection->storage_borrows_ ==
                                   std::numeric_limits<std::uint32_t>::max()) {
    std::abort();
  }
  ++connection->storage_borrows_;
}

// Release one storage borrow after all of its Connection users have unwound.
// Reclamation remains deferred to the worker's retired-connection sweep; other
// borrows and pending I/O must also drain. Null pointers and counter underflow
// fail-stop. Calls must be balanced with BorrowConnectionStorage.
inline void ReleaseConnectionStorage(Connection* connection) noexcept {
  if (connection == nullptr || connection->storage_borrows_ == 0) {
    std::abort();
  }
  --connection->storage_borrows_;
}

// Worker-local RAII borrow for a session that can outlive transport closure.
// The worker must remain alive until this guard and all other users unwind.
[[nodiscard]] inline auto MakeConnectionStorageBorrow(
    Connection* connection) noexcept {
  BorrowConnectionStorage(connection);
  return absl::MakeCleanup(
      [connection]() noexcept { ReleaseConnectionStorage(connection); });
}

using ConnectionStorageBorrow = decltype(MakeConnectionStorageBorrow(nullptr));

}  // namespace bycorf

#endif  // BYCORF_NET_CONNECTION_H_
