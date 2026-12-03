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

#ifndef BYCORF_IO_DPDK_BACKEND_H_
#define BYCORF_IO_DPDK_BACKEND_H_

#include <memory>

#include "absl/status/statusor.h"
#include "bycorf/io/io_uring_backend.h"

namespace bycorf {
// One instance per existing Worker. io_uring retains storage, timers and
// MSG_RING wakeups; accepted IPv4 TCP streams run in the worker's FreeBSD VNET.
class DpdkBackend {
 public:
  // Borrows the worker-owned ring; it must outlive this backend.
  explicit DpdkBackend(IoUringBackend& kernel);
  ~DpdkBackend();
  // Called once before Runtime creates worker threads. Configures one DPDK
  // port and bounded software queues using BYCORF_DPDK_* environment settings.
  // Rejects counts exceeding build capacity or available EAL registrations
  // before configuring the port. RSS additionally requires one pair per worker.
  // Adaptive mode requires usable RX notifications on every queue; unsupported
  // devices fail startup rather than silently selecting poll mode.
  static absl::Status PrepareRuntime(unsigned workers);
  // Call once after application startup allocations (including SPDK buffers
  // and qpairs) and before publishing service readiness. Logs remaining EAL
  // capacity, the network growth allowance, and host hugepages; returns an
  // error if any populated heap cannot meet the allowance. This is a startup
  // admission check, not a reservation or a guarantee for runtime hotplug.
  // Does not initialize EAL; with DPDK networking disabled it is a no-op.
  static absl::Status CheckMemoryBudget();
  // Startup-only port placement. Every segment is steered to the same member
  // of this service's worker set; non-listening control workers are excluded.
  static absl::Status ConfigureListenerWorkers(
      std::uint16_t port, std::span<const unsigned> workers);
  // Release peers waiting for worker 0 if any worker fails during startup.
  static void AbortStartup(const absl::Status& reason);
  static void StopRuntime();
  // The worker initializes the borrowed ring before attaching networking.
  absl::Status Init(const IoBackendOptions&, Worker*);
  void Shutdown();
  // Drive native packet/TCP work only; the worker separately polls io_uring.
  bool Poll();
  // Owner-thread sleep protocol. Every PrepareWait call, including a partial
  // failure or a polling veto, must be paired with FinishWait before retrying.
  // True allows the worker to recheck all sources; false requires polling.
  absl::StatusOr<bool> PrepareWait();
  // Call after Poll: checks residual software work and notification health.
  bool CanWait() const;
  // Bound the caller's timeout by the current BSD deadline (-1 is infinite).
  int WaitTimeout(int timeout_ms) const;
  // Release this attempt's parked state and RX interrupt, even if no wait ran.
  // Outstanding notification polls retain their tag/fd until completion.
  // waited records entry to the shared ring wait for diagnostic accounting.
  absl::Status FinishWait(bool waited);
  // Flush native TX work without submitting the borrowed kernel ring.
  void Flush();
  absl::Status SubmitSend(const RegisteredFile&, std::span<const std::byte>,
                          IoCompletion*);
  absl::Status SubmitConnect(int fd, const sockaddr*, socklen_t, IoCompletion*);
  absl::Status SubmitSendMsg(const RegisteredFile&, const msghdr*,
                             IoCompletion*);
  absl::Status SubmitAcceptMultishot(int fd, IoCompletion*);
  absl::Status SubmitCancel(IoCompletion*);
  absl::Status StartRecvMultishot(Connection*);
  absl::Status SubmitCancelRecv(Connection*, IoCompletion*);
  absl::Status StartPeerDisconnectPoll(Connection*);
  absl::Status CancelPeerDisconnectPoll(Connection*);
  std::span<const std::byte> ViewRecvBuffer(const Connection*, std::uint16_t,
                                            std::size_t, std::size_t) const;
  void ReleaseRecvBuffer(Connection*, std::uint16_t);

  // Socket helpers require the owning worker thread. Return host errno values.
  static int Listen(const sockaddr* address, socklen_t length, int backlog);
  static int OpenClient(int family);
  // Closes transport immediately. Pending operations retain the handle slot
  // until their completions retire, after which another socket may reuse it.
  static int Close(int handle) noexcept;
  // Query receive queue and shutdown state of a worker-owned FreeBSD socket.
  static bool IsReceiveIdle(int handle) noexcept;
  static int PeerName(int handle, sockaddr*, socklen_t*) noexcept;

 private:
  IoUringBackend& kernel_;
  class Impl;
  static thread_local Impl* current_;
  std::unique_ptr<Impl> impl_;
};
}  // namespace bycorf

#endif
