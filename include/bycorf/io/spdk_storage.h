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

#ifndef BYCORF_IO_SPDK_STORAGE_H_
#define BYCORF_IO_SPDK_STORAGE_H_

#include <sys/uio.h>

#include <cstddef>
#include <cstdint>
#include <deque>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "bycorf/io/backend_options.h"
#include "bycorf/io/completion.h"
#include "bycorf/io/storage.h"

struct spdk_nvme_qpair;
struct spdk_nvme_ns;
struct spdk_nvme_cpl;

namespace bycorf {

class Worker;

struct SpdkStorageDeviceInfo {
  std::size_t io_alignment_ = 0;
  std::uint64_t size_bytes_ = 0;
  std::string controller_id_;
  unsigned io_queue_count_ = 0;
};

struct SpdkPollResult {
  bool did_work_ = false;
  std::uint32_t completions_ = 0;
};

// SPDK paths use spdk://<PCI-domain>:<bus>:<device>.<function>/<nsid>, for
// example spdk://69f9:00:00.0/1.  The namespace defaults to 1.
bool IsSpdkStoragePath(std::string_view path) noexcept;
// Probe before each startup, after any previous workers have stopped. This
// reacquires one temporary metadata queue per controller on a warm restart.
absl::StatusOr<SpdkStorageDeviceInfo> ProbeSpdkStorage(std::string_view path);

// Blocking startup metadata I/O, before worker queues are created. These calls
// serialize on the controller's metadata mutex and poll until completion; they
// do not suspend a worker coroutine. All calls must finish before
// ReleaseSpdkStorageMetadataQpairs(). Worker request and shutdown paths must
// use the asynchronous storage API instead.
namespace spdk::sync {

// Read into ordinary memory through an internally allocated DMA buffer.
// Offset and length must satisfy the device's sector alignment.
absl::Status Read(std::string_view path, std::span<std::byte> output,
                  std::uint64_t offset);
// Write from ordinary memory through an internally allocated DMA buffer.
// Offset and length must satisfy the device's sector alignment. If flush is
// true, success also means the subsequent device flush has completed.
absl::Status Write(std::string_view path, std::span<const std::byte> input,
                   std::uint64_t offset, bool flush);

// Read directly into caller-owned DMA memory, with no temporary allocation or
// payload copy. The nonempty buffer, offset and length must satisfy the
// device's sector alignment. Keep the buffer alive through the call.
absl::Status ReadDma(std::string_view path, std::span<std::byte> output,
                     std::uint64_t offset);
// Write directly from caller-owned DMA memory under the same lifetime and
// alignment requirements as ReadDma; the input is never modified. If flush is
// true, success also means the subsequent device flush has completed.
absl::Status WriteDma(std::string_view path, std::span<const std::byte> input,
                      std::uint64_t offset, bool flush);

}  // namespace spdk::sync

// Releases the temporary qpairs used by synchronous metadata I/O. Call after
// metadata preparation and before allocating per-worker qpairs.
void ReleaseSpdkStorageMetadataQpairs() noexcept;

// Storage buffers use ordinary aligned memory or pinned DMA memory according
// to the frozen process selection. Free must use the same allocation regime.
void* AllocateStorageBuffer(std::size_t bytes, std::size_t alignment) noexcept;
void FreeStorageBuffer(void* buffer, std::size_t alignment) noexcept;

#if BYCORF_KERNEL_BYPASS

// Worker-owned asynchronous storage. Successful submissions retain access to
// the caller's buffer/tag until completion, including while waiting for qpair
// capacity. The backend owns waiting request metadata; each tag represents one
// unfinished request. Submit methods never dispatch completions inline. Poll
// drives both device completions and deferred submissions.
class SpdkBackend {
 public:
  SpdkBackend() = default;
  SpdkBackend(const SpdkBackend&) = delete;
  SpdkBackend& operator=(const SpdkBackend&) = delete;
  ~SpdkBackend();

  // Initialize only the storage backend embedded in worker.
  absl::Status Init(Worker* worker);
  void Shutdown();
  // Owner-thread state: true after successful Init until Shutdown finishes
  // draining, including callbacks that submit more work during that drain.
  bool IsInitialized() const noexcept { return worker_ != nullptr; }

  absl::Status RegisterFixedFiles(unsigned count);
  absl::Status RegisterBuffers(std::span<const iovec> buffers);
  absl::Status SubmitOpenDirect(std::string_view path, int flags, mode_t mode,
                                FixedFile file, IoCompletion* tag);
  absl::Status SubmitCloseDirect(FixedFile file, IoCompletion* tag);
  // Fixed-buffer submissions borrow the descriptor only for this call;
  // deferred requests own their buffer address, length and device offset.
  absl::Status SubmitReadFixed(FixedFile file, const FixedBuffer& buffer,
                               std::uint64_t offset, IoCompletion* tag);
  absl::Status SubmitRead(FixedFile file, std::span<std::byte> buffer,
                          std::uint64_t offset, IoCompletion* tag);
  absl::Status SubmitWrite(FixedFile file, std::span<const std::byte> buffer,
                           std::uint64_t offset, IoCompletion* tag);
  absl::Status SubmitWriteFixed(FixedFile file, const FixedBuffer& buffer,
                                std::uint64_t offset, IoCompletion* tag);
  absl::Status SubmitFdatasync(FixedFile file, IoCompletion* tag);

  // Deliver completions on the owning worker, with its worker TLS bound.
  // This also applies when Shutdown drains outstanding requests.
  SpdkPollResult Poll(unsigned max_completions = 0);
  bool HasOutstanding() const noexcept {
    return outstanding_ != 0 || !pending_completions_.empty();
  }
  void CompleteRequest(IoCompletion* tag, int result);

 private:
  struct PendingIo {
    IoCompletion* tag_ = nullptr;
    void* buffer_ = nullptr;
    std::uint64_t lba_ = 0;
    std::uint32_t count_ = 0;
    // Only retries resolve this index. The fixed-file table cannot be resized
    // or an open entry closed while accepted I/O (including deferred I/O)
    // remains outstanding, so the namespace and qpair stay valid.
    FixedFile file_;
    enum class Operation {
      kRead,
      kWrite,
      kFlush
    } operation_ = Operation::kRead;
  };

  struct OpenFile {
    void* device_ = nullptr;
    spdk_nvme_qpair* qpair_ = nullptr;
    std::size_t channel_index_ = 0;
  };

  struct ControllerChannel {
    void* controller_ = nullptr;
    spdk_nvme_qpair* qpair_ = nullptr;
    unsigned open_files_ = 0;
    std::deque<PendingIo> pending_{};
  };

  absl::Status SubmitIo(FixedFile file, void* buffer, std::size_t bytes,
                        std::uint64_t offset, bool write, IoCompletion* tag);
  int TrySubmit(const PendingIo& request, spdk_nvme_ns* ns,
                spdk_nvme_qpair* qpair);
  absl::Status SubmitOrDefer(const PendingIo& request, spdk_nvme_ns* ns,
                             std::size_t channel_index);
  absl::Status QueuePending(const PendingIo& request,
                            std::size_t channel_index);
  void RetryDeferred(std::size_t channel_index, unsigned limit,
                     SpdkPollResult& result);
  OpenFile* Lookup(FixedFile file);
  static void CompleteAsync(void* context, const spdk_nvme_cpl* completion);

  // Binding is also the initialized state; retain it through shutdown drains.
  Worker* worker_ = nullptr;
  std::vector<OpenFile> files_;
  std::vector<ControllerChannel> channels_;
  std::vector<std::pair<IoCompletion*, int>> pending_completions_;
  std::size_t next_poll_channel_ = 0;
  // Completion callbacks may open/close files and invalidate channel indices.
  std::size_t channel_generation_ = 0;
  std::size_t outstanding_ = 0;
};

#endif  // BYCORF_KERNEL_BYPASS

}  // namespace bycorf

#endif  // BYCORF_IO_SPDK_STORAGE_H_
