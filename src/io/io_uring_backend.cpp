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

#include "bycorf/io/io_uring_backend.h"

#include <linux/io_uring.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/utsname.h>
#include <unistd.h>

#include <algorithm>
#include <bit>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>

#include "absl/base/attributes.h"
#include "bycorf/io/backend_options.h"
#include "bycorf/runtime/worker.h"
#include "spdlog/spdlog.h"

namespace bycorf {

namespace {

constexpr std::uintptr_t kRecvTag = 1;
constexpr std::uintptr_t kPeerDisconnectTag = 2;
constexpr std::uintptr_t kConnectionTagMask = 3;
static_assert(alignof(Connection) > kConnectionTagMask);
int kWakePollTag = 0;       // CQE user_data sentinel: wake eventfd poll
int kCrossCoreWakeTag = 0;  // CQE user_data sentinel: cross-core MSG_RING wake
int kPeerDisconnectCancelTag = 0;
// CQE user_data sentinel for fire-and-forget cancel requests (SubmitCancel):
// the request's own completion carries no state and is dropped on dispatch.
int kCancelRequestTag = 0;

std::int64_t NowMs() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

void* EncodeMultishotData(Connection* connection) {
  return reinterpret_cast<void*>(reinterpret_cast<std::uintptr_t>(connection) |
                                 kRecvTag);
}

bool IsMultishotData(void* data) {
  return (reinterpret_cast<std::uintptr_t>(data) & kConnectionTagMask) ==
         kRecvTag;
}

Connection* DecodeMultishotConnection(void* data) {
  return reinterpret_cast<Connection*>(reinterpret_cast<std::uintptr_t>(data) &
                                       ~kConnectionTagMask);
}

void* EncodePeerDisconnectData(Connection* connection) {
  return reinterpret_cast<void*>(reinterpret_cast<std::uintptr_t>(connection) |
                                 kPeerDisconnectTag);
}

bool IsPeerDisconnectData(void* data) {
  return (reinterpret_cast<std::uintptr_t>(data) & kConnectionTagMask) ==
         kPeerDisconnectTag;
}

Connection* DecodePeerDisconnectConnection(void* data) {
  return reinterpret_cast<Connection*>(reinterpret_cast<std::uintptr_t>(data) &
                                       ~kConnectionTagMask);
}

// Keep error classification and message allocation out of Submit's common
// success path, including when link-time optimization is enabled.
ABSL_ATTRIBUTE_COLD ABSL_ATTRIBUTE_NOINLINE absl::Status SubmitError(int rc) {
  if (rc == -EBUSY || rc == -EINTR || rc == -EAGAIN) {
    return absl::UnavailableError("io_uring submission temporarily blocked");
  }
  return absl::InternalError("io_uring_submit_and_get_events failed: " +
                             std::string(std::strerror(-rc)));
}

absl::Status RingSetupError(int rc, unsigned ring_entries) {
  if (rc == -ENOMEM) {
    return absl::ResourceExhaustedError(
        "io_uring setup exhausted locked memory; raise memlock");
  }
  std::string message = "io_uring setup failed: ";
  message += std::strerror(-rc);
  if (rc == -EINVAL) {
    // The kernel rejects both a flag that it does not know and a ring size out
    // of range with EINVAL, so name both. IORING_SETUP_DEFER_TASKRUN is the
    // newest flag that Init() passes.
    message += "; Linux 6.1 or newer is required";
    if (utsname name{}; ::uname(&name) == 0) {
      message += ", this is ";
      message += name.release;
    }
    message += "; also check ring_entries_, which is ";
    message += std::to_string(ring_entries);
    message += " and must be from 1 to 32768";
  } else if (rc == -EPERM || rc == -ENOSYS) {
    message +=
        "; check the kernel.io_uring_disabled setting and the seccomp profile "
        "of the container";
  } else {
    return absl::InternalError(message);
  }
  return absl::FailedPreconditionError(message);
}

}  // namespace

IoUringBackend::~IoUringBackend() { Shutdown(); }

absl::Status IoUringBackend::Init(const IoBackendOptions& options,
                                  Worker* worker, int wake_fd) {
  if (initialized_) {
    return absl::OkStatus();
  }
  worker_ = worker;
  options_ = options;

  io_uring_params params{};
  params.flags = IORING_SETUP_DEFER_TASKRUN | IORING_SETUP_COOP_TASKRUN |
                 IORING_SETUP_TASKRUN_FLAG | IORING_SETUP_SINGLE_ISSUER;
  const int rc =
      io_uring_queue_init_params(options.ring_entries_, &ring_, &params);
  if (rc < 0) return RingSetupError(rc, options.ring_entries_);
  // We rely on IORING_FEAT_NODROP: the kernel queues overflowed completions
  // instead of dropping them (and makes submit return -EBUSY as backpressure).
  if ((params.features & IORING_FEAT_NODROP) == 0) {
    io_uring_queue_exit(&ring_);
    return absl::Status(
        absl::StatusCode::kFailedPrecondition,
        "io_uring lacks IORING_FEAT_NODROP (kernel >= 5.5 required)");
  }

  if (wake_fd >= 0) {
    wake_event_fd_ = wake_fd;
    owns_wake_fd_ = false;
  } else {
    wake_event_fd_ = ::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    owns_wake_fd_ = true;
    if (wake_event_fd_ < 0) {
      io_uring_queue_exit(&ring_);
      return absl::Status(absl::StatusCode::kInternal, "eventfd failed");
    }
  }

  initialized_ = true;
  // Resource registration must happen before any SQE is prepared. In
  // particular, IORING_REGISTER_PBUF_RING may fail with EINVAL when the wake
  // poll SQE is already pending in the submission queue.
  if (!InitMultishotRecv()) {
    initialized_ = false;
    if (owns_wake_fd_) {
      ::close(wake_event_fd_);
    }
    wake_event_fd_ = -1;
    io_uring_queue_exit(&ring_);
    return absl::Status(absl::StatusCode::kInternal,
                        "multishot recv setup failed");
  }
  if (!ArmWakePoll()) {
    if (multishot_ring_.ring_ != nullptr) {
      io_uring_free_buf_ring(&ring_, multishot_ring_.ring_,
                             multishot_ring_.entries_,
                             MultishotBufferRing::kGroupId);
    }
    initialized_ = false;
    if (owns_wake_fd_) {
      ::close(wake_event_fd_);
    }
    wake_event_fd_ = -1;
    io_uring_queue_exit(&ring_);
    multishot_ring_ = {};
    recv_multishot_enabled_ = false;
    return absl::Status(absl::StatusCode::kInternal,
                        "worker wake poll setup failed");
  }
  return absl::OkStatus();
}

void IoUringBackend::Shutdown() {
  if (!initialized_) {
    return;
  }
  // Teardown abandons suspended callers only after the ring is quiesced. Stop
  // accepting work and drop software references before their frames can die;
  // do not issue queued socket operations during shutdown.
  initialized_ = false;
  pending_io_.clear();
  pending_completions_.clear();
  may_have_unsubmitted_cancels_ = false;
  recv_rearm_queue_.clear();
  if (multishot_ring_.ring_ != nullptr) {
    io_uring_free_buf_ring(&ring_, multishot_ring_.ring_,
                           multishot_ring_.entries_,
                           MultishotBufferRing::kGroupId);
  }
  UnregisterStorageResources();
  wake_poll_armed_ = false;
  if (wake_event_fd_ >= 0) {
    if (owns_wake_fd_) {
      ::close(wake_event_fd_);
    }
    wake_event_fd_ = -1;
  }
  io_uring_queue_exit(&ring_);
  multishot_ring_ = {};
  recv_multishot_enabled_ = false;
  initialized_ = false;
}

absl::Status IoUringBackend::RegisterFixedFiles(unsigned count) {
  if (!initialized_ || count == 0 || fixed_files_registered_) {
    return absl::Status(absl::StatusCode::kFailedPrecondition,
                        "invalid fixed-file table registration");
  }
  const int rc = io_uring_register_files_sparse(&ring_, count);
  if (rc < 0) {
    return absl::Status(absl::StatusCode::kResourceExhausted,
                        "io_uring_register_files_sparse failed");
  }
  fixed_files_registered_ = true;
  return absl::OkStatus();
}

absl::Status IoUringBackend::RegisterBuffers(std::span<const iovec> buffers) {
  if (!initialized_ || buffers.empty() || buffers_registered_) {
    return absl::Status(absl::StatusCode::kFailedPrecondition,
                        "invalid registered-buffer setup");
  }
  const int rc = io_uring_register_buffers(
      &ring_, buffers.data(), static_cast<unsigned>(buffers.size()));
  if (rc < 0) {
    return absl::Status(absl::StatusCode::kResourceExhausted,
                        "io_uring_register_buffers failed; raise memlock");
  }
  buffers_registered_ = true;
  return absl::OkStatus();
}

void IoUringBackend::UnregisterStorageResources() {
  if (buffers_registered_) {
    io_uring_unregister_buffers(&ring_);
    buffers_registered_ = false;
  }
  if (fixed_files_registered_) {
    io_uring_unregister_files(&ring_);
    fixed_files_registered_ = false;
  }
}

template <typename Prepare>
absl::Status IoUringBackend::SubmitOrQueue(Prepare prepare) {
  bool prepared = false;
  // Older accepted work retains priority. Preparation runs synchronously and
  // is never retained; only the prepared descriptor can enter the queue.
  // Never submit/reap here: callers install their continuation afterwards.
  if (initialized_ && pending_io_.empty()) [[likely]] {
    if (auto* sqe = AcquireSqe()) [[likely]] {
      prepare(sqe);
      prepared = true;
    }
  }
  // Construct the shared return object after SQE writes so GCC LTO can fold
  // the successful result in callers. Keep one named return object: returning
  // a separate Status from the slow path adds a protected stack temporary
  // without LTO.
  absl::Status status;
  if (!prepared) QueuePrepared(prepare, &status);
  return status;
}

// Keep the temporary SQE and queue allocation in a separate frame, so ordinary
// submissions do not construct or copy a temporary SQE. Backlogs can be
// sustained, so this helper is not cold.
template <typename Prepare>
ABSL_ATTRIBUTE_NOINLINE void IoUringBackend::QueuePrepared(
    Prepare prepare, absl::Status* status) {
  if (!initialized_) {
    *status = absl::FailedPreconditionError("backend is not initialized");
    return;
  }
  io_uring_sqe prepared{};
  prepare(&prepared);
  pending_io_.push_back(PendingIo{prepared});
}

absl::Status IoUringBackend::SubmitOpenDirect(std::string_view path, int flags,
                                              mode_t mode, FixedFile file,
                                              IoCompletion* tag) {
  if (!fixed_files_registered_ || path.empty()) {
    return absl::Status(absl::StatusCode::kFailedPrecondition,
                        "fixed-file table is not registered");
  }
  return SubmitOrQueue([=](io_uring_sqe* sqe) {
    io_uring_prep_openat_direct(sqe, AT_FDCWD, path.data(), flags, mode,
                                file.index_);
    io_uring_sqe_set_data(sqe, tag);
  });
}

absl::Status IoUringBackend::SubmitCloseDirect(FixedFile file,
                                               IoCompletion* tag) {
  return SubmitOrQueue([=](io_uring_sqe* sqe) {
    io_uring_prep_close_direct(sqe, file.index_);
    io_uring_sqe_set_data(sqe, tag);
  });
}

absl::Status IoUringBackend::SubmitReadFixed(FixedFile file,
                                             const FixedBuffer& buffer,
                                             std::uint64_t offset,
                                             IoCompletion* tag) {
  return SubmitOrQueue([=](io_uring_sqe* sqe) {
    io_uring_prep_read_fixed(sqe, static_cast<int>(file.index_), buffer.data_,
                             static_cast<unsigned>(buffer.size_), offset,
                             buffer.index_);
    sqe->flags |= IOSQE_FIXED_FILE;
    io_uring_sqe_set_data(sqe, tag);
  });
}

absl::Status IoUringBackend::SubmitRead(FixedFile file,
                                        std::span<std::byte> buffer,
                                        std::uint64_t offset,
                                        IoCompletion* tag) {
  return SubmitOrQueue([=](io_uring_sqe* sqe) {
    io_uring_prep_read(sqe, static_cast<int>(file.index_), buffer.data(),
                       static_cast<unsigned>(buffer.size()), offset);
    sqe->flags |= IOSQE_FIXED_FILE;
    io_uring_sqe_set_data(sqe, tag);
  });
}

absl::Status IoUringBackend::SubmitWrite(FixedFile file,
                                         std::span<const std::byte> buffer,
                                         std::uint64_t offset,
                                         IoCompletion* tag) {
  return SubmitOrQueue([=](io_uring_sqe* sqe) {
    io_uring_prep_write(sqe, static_cast<int>(file.index_), buffer.data(),
                        static_cast<unsigned>(buffer.size()), offset);
    sqe->flags |= IOSQE_FIXED_FILE;
    io_uring_sqe_set_data(sqe, tag);
  });
}

absl::Status IoUringBackend::SubmitWriteFixed(FixedFile file,
                                              const FixedBuffer& buffer,
                                              std::uint64_t offset,
                                              IoCompletion* tag) {
  return SubmitOrQueue([=](io_uring_sqe* sqe) {
    io_uring_prep_write_fixed(sqe, static_cast<int>(file.index_), buffer.data_,
                              static_cast<unsigned>(buffer.size_), offset,
                              buffer.index_);
    sqe->flags |= IOSQE_FIXED_FILE;
    io_uring_sqe_set_data(sqe, tag);
  });
}

absl::Status IoUringBackend::SubmitFdatasync(FixedFile file,
                                             IoCompletion* tag) {
  return SubmitOrQueue([=](io_uring_sqe* sqe) {
    io_uring_prep_fsync(sqe, static_cast<int>(file.index_),
                        IORING_FSYNC_DATASYNC);
    sqe->flags |= IOSQE_FIXED_FILE;
    io_uring_sqe_set_data(sqe, tag);
  });
}

absl::Status IoUringBackend::SubmitTimeout(const __kernel_timespec& timeout,
                                           IoCompletion* tag) {
  // The SQE retains the caller's timespec, never a copy in the short-lived
  // preparation callback.
  auto* timeout_ptr = const_cast<__kernel_timespec*>(&timeout);
  return SubmitOrQueue([timeout_ptr, tag](io_uring_sqe* sqe) {
    io_uring_prep_timeout(sqe, timeout_ptr, 0, 0);
    io_uring_sqe_set_data(sqe, tag);
  });
}

absl::Status IoUringBackend::SubmitDeadline(const __kernel_timespec& deadline,
                                            IoCompletion* tag) {
  auto* deadline_ptr = const_cast<__kernel_timespec*>(&deadline);
  return SubmitOrQueue([deadline_ptr, tag](io_uring_sqe* sqe) {
    io_uring_prep_timeout(sqe, deadline_ptr, 0, IORING_TIMEOUT_ABS);
    io_uring_sqe_set_data(sqe, tag);
  });
}

io_uring_sqe* IoUringBackend::AcquireSqe() {
  if (!initialized_) {
    return nullptr;
  }
  return io_uring_get_sqe(&ring_);
}

IoUringBackend::PendingIo::PendingIo(const io_uring_sqe& sqe) noexcept
    : descriptor_(std::bit_cast<decltype(descriptor_)>(sqe)) {}

io_uring_sqe IoUringBackend::PendingIo::descriptor() const noexcept {
  return std::bit_cast<io_uring_sqe>(descriptor_);
}

bool IoUringBackend::DrainPending() {
  if (pending_io_.empty()) [[likely]]
    return false;
  bool prepared = false;
  // At most one SQ's capacity is prepared per pass. Submissions and completion
  // polling, rather than a producer-side busy loop, provide the next pass.
  while (!pending_io_.empty()) {
    auto* sqe = AcquireSqe();
    if (sqe == nullptr) break;
    *sqe = pending_io_.front().descriptor();
    pending_io_.pop_front();
    prepared = true;
  }
  return prepared;
}

bool IoUringBackend::HasPending() const noexcept {
  return initialized_ &&
         (!pending_io_.empty() || !pending_completions_.empty() ||
          io_uring_sq_ready(&ring_) != 0);
}

bool IoUringBackend::DrainPendingCompletions() {
  if (pending_completions_.empty()) return false;
  // A completion can submit/cancel other operations. Detach this round before
  // dispatch, so new completions wait for the next event-loop pass.
  std::vector<PendingCompletion> completions;
  completions.swap(pending_completions_);
  for (const auto& completion : completions) {
    io_uring_cqe cqe{};
    cqe.user_data = completion.user_data_;
    cqe.res = completion.result_;
    DispatchCqe(&cqe);
  }
  return true;
}

template <typename Predicate>
bool IoUringBackend::CancelUnsubmittedMatching(Predicate matches, int result) {
  if (!initialized_) return false;
  bool cancelled = false;
  auto retire = [&](const io_uring_sqe& sqe) {
    pending_completions_.push_back({sqe.user_data, result});
    cancelled = true;
  };
  // This ring is SINGLE_ISSUER without SQPOLL: the kernel only consumes SQEs
  // during this worker's enter calls. Between calls, even a flushed but not
  // consumed SQE is safe to neutralize. Include real SQEs, otherwise draining
  // a pending socket request just before close would reintroduce fd reuse.
  // We use neither SQE128 nor SQ_REWIND; liburing's SQ array is
  // identity-mapped.
  auto& sq = ring_.sq;
  for (unsigned head = io_uring_load_sq_head(&ring_); head != sq.sqe_tail;
       ++head) {
    auto& sqe = sq.sqes[head & sq.ring_mask];
    if (!matches(sqe)) continue;
    retire(sqe);
    sqe = {};
    io_uring_prep_nop(&sqe);
    io_uring_sqe_set_data(&sqe, &kCancelRequestTag);
  }
  for (auto it = pending_io_.begin(); it != pending_io_.end();) {
    const auto sqe = it->descriptor();
    if (!matches(sqe)) {
      ++it;
      continue;
    }
    retire(sqe);
    it = pending_io_.erase(it);
  }
  return cancelled;
}

absl::Status IoUringBackend::CancelByData(void* target, void* completion) {
  if (!initialized_) {
    return absl::FailedPreconditionError("backend is not initialized");
  }
  const auto data = reinterpret_cast<std::uintptr_t>(target);
  if (CancelUnsubmittedMatching(
          [data](const io_uring_sqe& sqe) { return sqe.user_data == data; })) {
    // No kernel cancel may outlive the synthetic target completion: its tag
    // address could be reused by a new operation before that cancel is issued.
    pending_completions_.push_back(
        {reinterpret_cast<std::uintptr_t>(completion), 0});
    return absl::OkStatus();
  }
  auto status = SubmitOrQueue([=](io_uring_sqe* sqe) {
    io_uring_prep_cancel(sqe, target, 0);
    io_uring_sqe_set_data(sqe, completion);
  });
  // Submission cannot dispatch completions inline. Mark the accepted cancel
  // here so ordinary operations never need to inspect their opcode.
  if (status.ok()) may_have_unsubmitted_cancels_ = true;
  return status;
}

void IoUringBackend::CancelUnsubmittedForFd(int fd) noexcept {
  if (fd < 0) return;
  CancelUnsubmittedMatching([fd](const io_uring_sqe& sqe) {
    if ((sqe.flags & IOSQE_FIXED_FILE) != 0 || sqe.fd != fd) return false;
    switch (sqe.opcode) {
      case IORING_OP_SEND:
      case IORING_OP_SENDMSG:
      case IORING_OP_RECV:
      case IORING_OP_ACCEPT:
      case IORING_OP_CONNECT:
      case IORING_OP_POLL_ADD:
        return true;
      default:
        return false;
    }
  });
}

absl::Status IoUringBackend::Submit() {
  // Enter does not dispatch application callbacks, so an empty software queue
  // stays empty through this call and needs no before/after drain checks.
  if (initialized_ && pending_io_.empty()) [[likely]] {
    // A DPDK worker may have only the wake poll and future timers for
    // millions of rounds. SINGLE_ISSUER without SQPOLL makes sq_ready
    // include short submissions. TASKRUN_FLAG advertises deferred work;
    // NODROP overflow must also force an enter even when the SQ is empty.
    // Poll and the final blocking wait still reap directly posted CQEs.
    if (DpdkNetworkEnabled() && io_uring_sq_ready(&ring_) == 0 &&
        !(IO_URING_READ_ONCE(*ring_.sq.kflags) &
          (IORING_SQ_TASKRUN | IORING_SQ_CQ_OVERFLOW)))
      return absl::OkStatus();
    const int rc = io_uring_submit_and_get_events(&ring_);
    if (rc >= 0) [[likely]]
      return absl::OkStatus();
    return SubmitError(rc);
  }
  return SubmitSlow();
}

// Keep deque draining out of the common Submit instruction footprint even
// under LTO. Do not mark this cold: draining can be frequent under pressure.
ABSL_ATTRIBUTE_NOINLINE absl::Status IoUringBackend::SubmitSlow() {
  if (!initialized_) {
    return absl::FailedPreconditionError("backend is not initialized");
  }
  DrainPending();
  const int rc = io_uring_submit_and_get_events(&ring_);
  // Consuming SQ entries releases space before any operation completes. Prepare
  // another bounded wave now; HasPending keeps the worker running to submit it.
  DrainPending();
  if (rc < 0) [[unlikely]]
    return SubmitError(rc);
  return absl::OkStatus();
}

bool IoUringBackend::InitMultishotRecv() {
  if (options_.recv_buffer_count_ == 0) {
    recv_multishot_enabled_ = false;
    spdlog::info(
        "provided-buffer ring disabled; using per-connection receive buffers");
    return true;
  }

  multishot_ring_.entries_ = options_.recv_buffer_count_;
  multishot_ring_.buffer_size_ = options_.recv_buffer_size_;

  int err = 0;
  multishot_ring_.ring_ = io_uring_setup_buf_ring(
      &ring_, multishot_ring_.entries_, MultishotBufferRing::kGroupId, 0, &err);
  if (multishot_ring_.ring_ == nullptr) {
    spdlog::warn(
        "io_uring_setup_buf_ring failed: {} ({}); falling back to "
        "per-connection io_uring recv",
        err, std::strerror(err < 0 ? -err : err));
    multishot_ring_ = {};
    recv_multishot_enabled_ = false;
    return true;
  }

  multishot_ring_.available_ = multishot_ring_.entries_;
  multishot_ring_.mask_ = io_uring_buf_ring_mask(multishot_ring_.entries_);
  multishot_ring_.storage_.resize(multishot_ring_.entries_ *
                                  multishot_ring_.buffer_size_);

  io_uring_buf_ring_init(multishot_ring_.ring_);
  for (unsigned i = 0; i < multishot_ring_.entries_; ++i) {
    void* addr =
        multishot_ring_.storage_.data() + i * multishot_ring_.buffer_size_;
    io_uring_buf_ring_add(
        multishot_ring_.ring_, addr, multishot_ring_.buffer_size_,
        static_cast<unsigned short>(i), multishot_ring_.mask_, i);
  }
  io_uring_buf_ring_advance(multishot_ring_.ring_,
                            static_cast<int>(multishot_ring_.entries_));
  recv_multishot_enabled_ = true;
  return true;
}

bool IoUringBackend::ArmWakePoll() {
  if (wake_event_fd_ < 0 || wake_poll_armed_) {
    return wake_event_fd_ >= 0;
  }
  auto status = SubmitOrQueue([this](io_uring_sqe* sqe) {
    io_uring_prep_poll_add(sqe, wake_event_fd_, POLLIN);
    io_uring_sqe_set_data(sqe, &kWakePollTag);
  });
  if (!status.ok()) return false;
  wake_poll_armed_ = true;
  return true;
}

void IoUringBackend::HandleWakePoll() {
  wake_poll_armed_ = false;
  if (wake_event_fd_ >= 0) {
    std::uint64_t value = 0;
    while (::read(wake_event_fd_, &value, sizeof(value)) == sizeof(value)) {
    }
    if (errno != EAGAIN && errno != EWOULDBLOCK) {
      spdlog::warn("worker wake read failed errno={}", errno);
    }
  }
  const bool stopping = worker_->NotifyWake();
  if (!stopping && !ArmWakePoll()) {
    spdlog::warn("failed to re-arm worker wake poll");
  }
}

absl::Status IoUringBackend::SubmitSend(const RegisteredFile& file,
                                        std::span<const std::byte> buffer,
                                        IoCompletion* tag) {
  return SubmitOrQueue([=](io_uring_sqe* sqe) {
    io_uring_prep_send(
        sqe, file.is_fixed_ ? static_cast<int>(file.fixed_index_) : file.fd_,
        buffer.data(), static_cast<unsigned>(buffer.size()), 0);
    if (file.is_fixed_) {
      sqe->flags |= IOSQE_FIXED_FILE;
    }
    io_uring_sqe_set_data(sqe, tag);
  });
}

absl::Status IoUringBackend::SubmitSendMsg(const RegisteredFile& file,
                                           const msghdr* message,
                                           IoCompletion* tag) {
  return SubmitOrQueue([=](io_uring_sqe* sqe) {
    io_uring_prep_sendmsg(
        sqe, file.is_fixed_ ? static_cast<int>(file.fixed_index_) : file.fd_,
        message, 0);
    if (file.is_fixed_) {
      sqe->flags |= IOSQE_FIXED_FILE;
    }
    io_uring_sqe_set_data(sqe, tag);
  });
}

absl::Status IoUringBackend::SubmitAcceptMultishot(int listen_fd,
                                                   IoCompletion* tag) {
  return SubmitOrQueue([=](io_uring_sqe* sqe) {
    io_uring_prep_multishot_accept(sqe, listen_fd, nullptr, nullptr,
                                   SOCK_NONBLOCK | SOCK_CLOEXEC);
    io_uring_sqe_set_data(sqe, tag);  // plain IoCompletion* — same path as send
  });
}

absl::Status IoUringBackend::SubmitConnect(int fd, const sockaddr* address,
                                           socklen_t address_length,
                                           IoCompletion* tag) {
  if (fd < 0 || address == nullptr || tag == nullptr) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "invalid connect request");
  }
  return SubmitOrQueue([=](io_uring_sqe* sqe) {
    io_uring_prep_connect(sqe, fd, address, address_length);
    io_uring_sqe_set_data(sqe, tag);
  });
}

absl::Status IoUringBackend::SubmitCancel(IoCompletion* target) {
  if (target == nullptr) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "cancel target must not be null");
  }
  return CancelByData(target, &kCancelRequestTag);
}

absl::Status IoUringBackend::StartRecvMultishot(Connection* connection) {
  if (connection == nullptr) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "connection must not be null");
  }
  if (connection->recv_armed_ || connection->closed_ || connection->closing_ ||
      connection->recv_paused_) {
    return absl::OkStatus();  // already armed / not arm-able (idempotent)
  }
  bool use_multishot =
      recv_multishot_enabled_ && connection->recv_mode_ == RecvMode::kMultishot;
  if (use_multishot && connection->recv_ring_exhausted_) {
    // Connections that do not read can hold every ring buffer. Receive into
    // this connection's own buffer until a quarter of the ring is free, so
    // that others can neither stop it nor make it re-arm in a loop.
    if (multishot_ring_.available_ < std::max(1U, multishot_ring_.entries_ / 4))
      use_multishot = false;
    else
      connection->recv_ring_exhausted_ = false;
  }
  if (!use_multishot && !connection->received_buffers_.empty()) {
    return absl::OkStatus();
  }
  // Allocate before acquiring an SQE: preparation must not throw after the
  // ring's local tail advances and expose a partially prepared operation.
  if (!use_multishot && connection->read_buffer_.empty()) {
    connection->read_buffer_.resize(options_.recv_buffer_size_);
  }
  auto status = SubmitOrQueue([connection, use_multishot](io_uring_sqe* sqe) {
    const int fd = connection->file_.is_fixed_
                       ? static_cast<int>(connection->file_.fixed_index_)
                       : connection->file_.fd_;
    if (use_multishot) {
      io_uring_prep_recv_multishot(sqe, fd, nullptr, 0, 0);
      sqe->flags |= IOSQE_BUFFER_SELECT;
      sqe->buf_group = MultishotBufferRing::kGroupId;
    } else {
      io_uring_prep_recv(sqe, fd, connection->read_buffer_.data(),
                         static_cast<unsigned>(connection->read_buffer_.size()),
                         0);
    }
    sqe->ioprio |= IORING_RECVSEND_POLL_FIRST;
    if (connection->file_.is_fixed_) {
      sqe->flags |= IOSQE_FIXED_FILE;
    }
    io_uring_sqe_set_data(sqe, EncodeMultishotData(connection));
  });
  if (!status.ok()) return status;
  connection->recv_armed_ = true;
  connection->recv_from_ring_ = use_multishot;
  connection->inflight_ops_ += 1;
  return absl::OkStatus();
}

absl::Status IoUringBackend::SubmitCancelRecv(Connection* connection,
                                              IoCompletion* tag) {
  if (connection == nullptr) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "invalid recv cancel request");
  }
  // Close needs only the receive's terminal CQE; a paused handoff also awaits
  // the cancellation request through its explicit completion tag.
  return CancelByData(
      EncodeMultishotData(connection),
      tag != nullptr ? static_cast<void*>(tag) : &kCancelRequestTag);
}

absl::Status IoUringBackend::StartPeerDisconnectPoll(Connection* connection) {
  if (connection == nullptr) {
    return absl::InvalidArgumentError("connection must not be null");
  }
  if (connection->peer_disconnect_poll_armed_ || connection->closed_ ||
      connection->closing_) {
    return absl::OkStatus();
  }
  auto status = SubmitOrQueue([connection](io_uring_sqe* sqe) {
    const int fd = connection->file_.is_fixed_
                       ? static_cast<int>(connection->file_.fixed_index_)
                       : connection->file_.fd_;
    io_uring_prep_poll_add(
        sqe, fd, static_cast<unsigned>(POLLERR | POLLHUP | POLLRDHUP));
    if (connection->file_.is_fixed_) sqe->flags |= IOSQE_FIXED_FILE;
    io_uring_sqe_set_data(sqe, EncodePeerDisconnectData(connection));
  });
  if (!status.ok()) return status;
  connection->peer_disconnect_poll_armed_ = true;
  connection->peer_disconnect_poll_cancel_requested_ = false;
  ++connection->inflight_ops_;
  return absl::OkStatus();
}

absl::Status IoUringBackend::CancelPeerDisconnectPoll(Connection* connection) {
  if (connection == nullptr || !connection->peer_disconnect_poll_armed_ ||
      connection->peer_disconnect_poll_cancel_requested_) {
    return absl::OkStatus();
  }
  auto status = CancelByData(EncodePeerDisconnectData(connection),
                             &kPeerDisconnectCancelTag);
  if (!status.ok()) return status;
  connection->peer_disconnect_poll_cancel_requested_ = true;
  return absl::OkStatus();
}

void IoUringBackend::RecycleMultishotBuffer(std::uint16_t buffer_id) {
  if (multishot_ring_.ring_ == nullptr ||
      buffer_id >= multishot_ring_.entries_) {
    return;
  }
  void* addr = multishot_ring_.storage_.data() +
               buffer_id * multishot_ring_.buffer_size_;
  io_uring_buf_ring_add(multishot_ring_.ring_, addr,
                        multishot_ring_.buffer_size_, buffer_id,
                        multishot_ring_.mask_, 0);
  io_uring_buf_ring_advance(multishot_ring_.ring_, 1);
  ++multishot_ring_.available_;
}

std::span<const std::byte> IoUringBackend::ViewRecvBuffer(
    const Connection* connection, std::uint16_t buffer_id, std::size_t offset,
    std::size_t length) const {
  const bool uses_ring = connection != nullptr && recv_multishot_enabled_ &&
                         connection->recv_mode_ == RecvMode::kMultishot;
  if (uses_ring && buffer_id != kConnectionBufferId) {
    if (buffer_id >= multishot_ring_.entries_ ||
        offset > multishot_ring_.buffer_size_ ||
        length > multishot_ring_.buffer_size_ - offset) {
      return {};
    }
    const auto* base = multishot_ring_.storage_.data() +
                       buffer_id * multishot_ring_.buffer_size_ + offset;
    return std::span<const std::byte>(base, length);
  }
  if (connection == nullptr || (buffer_id != 0 && !uses_ring) ||
      offset > connection->read_buffer_.size() ||
      length > connection->read_buffer_.size() - offset) {
    return {};
  }
  return std::span<const std::byte>(connection->read_buffer_.data() + offset,
                                    length);
}

void IoUringBackend::ReleaseRecvBuffer(Connection* connection,
                                       std::uint16_t buffer_id) {
  if (connection != nullptr && recv_multishot_enabled_ &&
      connection->recv_mode_ == RecvMode::kMultishot) {
    RecycleMultishotBuffer(buffer_id);
  }
}

void IoUringBackend::HandleMultishotRecv(Connection* connection,
                                         io_uring_cqe* cqe) {
  if (connection == nullptr) {
    return;
  }
  const bool has_buffer = (cqe->flags & IORING_CQE_F_BUFFER) != 0;
  const bool use_multishot = connection->recv_from_ring_;
  // The owner worker leaves kActive before processing any late receive.
  // Keep the redundant lifecycle flags out of the active receive path.
  const bool closing = connection->state_ != ConnectionState::kActive;
  assert(closing || (!connection->closing_ && !connection->closed_ &&
                     !connection->retired_));
  std::uint16_t buffer_id =
      recv_multishot_enabled_ && connection->recv_mode_ == RecvMode::kMultishot
          ? kConnectionBufferId
          : 0;
  if (has_buffer) {
    buffer_id =
        static_cast<std::uint16_t>(cqe->flags >> IORING_CQE_BUFFER_SHIFT);
    --multishot_ring_.available_;
  }
  bool notify_reader = false;
  bool keep_buffer = false;

  if (!closing) {
    if (cqe->res > 0 && (has_buffer || !use_multishot)) {
      if (options_.idle_timeout_ms_ > 0) connection->last_active_ms_ = NowMs();
      connection->received_buffers_.push_back(
          ReceivedBuffer{.buffer_id_ = buffer_id,
                         .size_ = static_cast<std::uint32_t>(cqe->res)});
      keep_buffer = has_buffer;
      notify_reader = true;
    } else if (cqe->res == 0) {
      connection->recv_eof_ = true;
      notify_reader = true;
    } else if (cqe->res == -ENOBUFS && use_multishot) {
      // The ring is empty. Keep the waiting reader; the F_MORE-cleared path
      // below re-arms with the connection's own buffer.
      connection->recv_ring_exhausted_ = true;
    } else if (cqe->res < 0 && cqe->res != -ECANCELED) {
      connection->last_error_ = absl::ErrnoToStatus(-cqe->res, "recv failed");
      notify_reader = true;
    } else if (cqe->res > 0) {
      connection->last_error_ =
          absl::Status(absl::StatusCode::kInternal,
                       "recv completion missing selected buffer");
      notify_reader = true;
    }
  }

  if (has_buffer && !keep_buffer) {
    RecycleMultishotBuffer(buffer_id);
  }

  if ((cqe->flags & IORING_CQE_F_MORE) == 0) {
    connection->recv_armed_ = false;
    if (connection->inflight_ops_ > 0) {
      connection->inflight_ops_ -= 1;
    }
    if (!closing && use_multishot && !connection->recv_paused_ &&
        !connection->recv_eof_) {
      // Re-arm after the completion batch so terminal receive accounting is
      // settled before another receive is accepted into the submission queue.
      if (!connection->needs_recv_rearm_) {
        connection->needs_recv_rearm_ = true;
        recv_rearm_queue_.push_back(connection);
      }
    } else if (connection->state_ != ConnectionState::kActive) {
      connection->state_ = ConnectionState::kDraining;
    }
  }

  // Resume the waiting reader (deferred via the worker's ready queue —
  // completion dispatch must not run coroutines inline).
  if (notify_reader && connection->read_waiter_) {
    auto waiter = connection->read_waiter_;
    connection->read_waiter_ = {};
    connection->read_inflight_ = false;
    worker_->Enqueue(waiter);
  }
}

void IoUringBackend::HandlePeerDisconnect(Connection* connection,
                                          io_uring_cqe* cqe) {
  if (connection == nullptr) return;
  connection->peer_disconnect_poll_armed_ = false;
  connection->peer_disconnect_poll_cancel_requested_ = false;
  if (connection->inflight_ops_ != 0) --connection->inflight_ops_;
  if (cqe->res < 0 || connection->state_ != ConnectionState::kActive) return;
  if ((cqe->res & (POLLERR | POLLHUP | POLLRDHUP)) == 0) return;
  if (connection->peer_disconnect_callback_ != nullptr) {
    connection->peer_disconnect_callback_(connection->peer_disconnect_context_);
  }
}

// A target may finish while its cancel still waits for SQ space. Retire that
// cancel before the callback can free/reuse its tag. Keep the scan and deque
// mutation outside the ordinary CQE dispatch instruction footprint.
ABSL_ATTRIBUTE_NOINLINE void IoUringBackend::RetireUnsubmittedCancels(
    std::uint64_t target) {
  bool other_cancels = false;
  CancelUnsubmittedMatching(
      [&](const io_uring_sqe& sqe) {
        if (sqe.opcode != IORING_OP_ASYNC_CANCEL) return false;
        if (sqe.addr == target) return true;
        other_cancels = true;
        return false;
      },
      -ENOENT);
  may_have_unsubmitted_cancels_ = other_cancels;
}

void IoUringBackend::DispatchCqe(io_uring_cqe* cqe) {
  if (may_have_unsubmitted_cancels_ && (cqe->flags & IORING_CQE_F_MORE) == 0)
      [[unlikely]] {
    RetireUnsubmittedCancels(cqe->user_data);
  }
  void* data = io_uring_cqe_get_data(cqe);
  if (data == &kWakePollTag) {
    HandleWakePoll();
  } else if (data == &kCrossCoreWakeTag) {
    // Cross-core wake marker; the worker drains its mailbox separately.
  } else if (data == &kPeerDisconnectCancelTag) {
    // The cancelled poll's own CQE retires the connection operation. The
    // cancel request completion carries no additional state.
  } else if (data == &kCancelRequestTag) {
    // SubmitCancel's request CQE (0 or -ENOENT) is informational only; the
    // cancelled operation's own CQE is what its owner waits for.
  } else if (IsMultishotData(data)) {
    HandleMultishotRecv(DecodeMultishotConnection(data), cqe);
  } else if (IsPeerDisconnectData(data)) {
    HandlePeerDisconnect(DecodePeerDisconnectConnection(data), cqe);
  } else {
    auto* op = static_cast<IoCompletion*>(data);
    if (op != nullptr) {
      // Translate native flags to neutral CompletionFlags (multishot accept
      // needs "more" to decide re-arm; one-shot send never carries it).
      const unsigned flags =
          (cqe->flags & IORING_CQE_F_MORE) ? kCompletionMore : kCompletionNone;
      op->Complete(*worker_, cqe->res, flags);
    }
  }
}

bool IoUringBackend::ReapCompletions() {
  unsigned head = 0;
  io_uring_cqe* cqe = nullptr;
  unsigned processed = 0;
  io_uring_for_each_cqe(&ring_, head, cqe) {
    DispatchCqe(cqe);
    ++processed;
  }
  if (processed != 0) {
    io_uring_cq_advance(&ring_, processed);
    return true;
  }
  return false;
}

void IoUringBackend::DrainRecvRearm() {
  if (recv_rearm_queue_.empty()) {
    return;
  }
  std::vector<Connection*> batch;
  batch.swap(recv_rearm_queue_);
  for (Connection* connection : batch) {
    connection->needs_recv_rearm_ = false;
    if (connection->state_ == ConnectionState::kActive &&
        !connection->closed_ && !connection->closing_ &&
        !connection->recv_eof_ && !connection->recv_paused_) {
      auto status = StartRecvMultishot(connection);
      if (!status.ok()) {
        connection->last_error_ = status;
      }
    }
  }
}

bool IoUringBackend::Poll() {
  if (!initialized_) return false;
  bool processed = ReapCompletions();
  if (!pending_completions_.empty() || !recv_rearm_queue_.empty() ||
      !pending_io_.empty()) [[unlikely]] {
    processed |= PollDeferred();
  }
  return processed;
}

// Poll's common path only checks queue metadata. Keep all deferred-work loops
// together without inlining them back into that path, including under LTO.
ABSL_ATTRIBUTE_NOINLINE bool IoUringBackend::PollDeferred() {
  bool processed = DrainPendingCompletions();
  DrainRecvRearm();
  processed |= DrainPending();
  return processed;
}

absl::Status IoUringBackend::SubmitPoll(int fd, unsigned events,
                                        IoCompletion* tag) {
  if (fd < 0 || tag == nullptr)
    return absl::InvalidArgumentError("invalid poll request");
  return SubmitOrQueue([=](io_uring_sqe* sqe) {
    io_uring_prep_poll_add(sqe, fd, events);
    io_uring_sqe_set_data(sqe, tag);
  });
}

bool IoUringBackend::Wait(int timeout_ms) {
  // A queued operation may be the very operation whose CQE would wake us.
  // Return to the owner loop to enter/submit it before blocking for
  // completions.
  if (HasPending()) return true;
  io_uring_cqe* cqe = nullptr;
  int rc = 0;
  if (timeout_ms >= 0) {
    __kernel_timespec ts{
        .tv_sec = timeout_ms / 1000,
        .tv_nsec = static_cast<long long>(timeout_ms % 1000) * 1000 * 1000,
    };
    rc = io_uring_wait_cqe_timeout(&ring_, &cqe, &ts);
    if (rc == -ETIME) {
      return true;  // tick: no completion, caller handles idle/reclaim
    }
  } else {
    rc = io_uring_wait_cqe(&ring_, &cqe);
  }
  if (rc == -EINTR || rc == -EAGAIN) {
    // A signal (debugger attach, profiler, timer) or a transient kernel
    // shortage aborts the wait without a completion. Neither is fatal: the
    // ring is intact and the caller re-enters on the next round.
    return true;
  }
  if (rc < 0) {
    spdlog::error("backend wait_cqe failed rc={}", rc);
    return false;
  }
  DispatchCqe(cqe);
  io_uring_cqe_seen(&ring_, cqe);
  Poll();  // drain any other ready completions + re-arm recvs
  return true;
}

void IoUringBackend::WakeRemote(int peer_ring_fd) noexcept {
  (void)SubmitOrQueue([peer_ring_fd](io_uring_sqe* sqe) {
    io_uring_prep_msg_ring(sqe, peer_ring_fd, 0,
                           reinterpret_cast<std::uintptr_t>(&kCrossCoreWakeTag),
                           0);
    io_uring_sqe_set_data(sqe, &kCrossCoreWakeTag);
  });
}

void IoUringBackend::WakeSelf() noexcept {
  if (wake_event_fd_ < 0) {
    return;
  }
  const std::uint64_t one = 1;
  const ssize_t result = ::write(wake_event_fd_, &one, sizeof(one));
  (void)result;
}

}  // namespace bycorf
