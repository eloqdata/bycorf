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

#include "bycorf/io/spdk_storage.h"

#if BYCORF_KERNEL_BYPASS

#include <fcntl.h>
#include <pthread.h>
#include <spdk/env.h>
#include <spdk/nvme.h>

#include <algorithm>
#include <bit>
#include <cerrno>
#include <charconv>
#include <cstdio>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <string>
#include <unordered_map>
#include <utility>

#include "absl/base/attributes.h"
#include "bycorf/io/dpdk_environment.h"
#include "bycorf/runtime/worker.h"

namespace bycorf {
namespace {

constexpr std::string_view kSpdkPrefix = "spdk://";

ABSL_ATTRIBUTE_COLD ABSL_ATTRIBUTE_NOINLINE absl::Status SubmitError(int rc) {
  return absl::Status(absl::StatusCode::kUnavailable,
                      "SPDK I/O submission failed: rc=" + std::to_string(rc));
}

ABSL_ATTRIBUTE_COLD ABSL_ATTRIBUTE_NOINLINE absl::Status
PendingAllocationError() {
  return absl::Status(absl::StatusCode::kResourceExhausted,
                      "SPDK pending request allocation failed");
}

struct ParsedPath {
  std::string traddr_;
  std::uint32_t nsid_ = 1;
  std::string canonical_;
};

struct SpdkController {
  std::string traddr_;
  spdk_nvme_ctrlr* ctrlr_ = nullptr;
  spdk_nvme_qpair* sync_qpair_ = nullptr;
  unsigned io_queue_count_ = 0;
  std::mutex sync_mutex_;
};

struct SpdkDevice {
  std::string path_;
  std::string traddr_;
  std::uint32_t nsid_ = 1;
  SpdkController* controller_ = nullptr;
  spdk_nvme_ns* ns_ = nullptr;
  std::uint32_t sector_size_ = 0;
  // Discovery accepts only nonzero powers of two. Cache their exponent so
  // request validation and LBA conversion need no variable integer division.
  unsigned sector_shift_ = 0;
  std::uint64_t size_bytes_ = 0;
};

struct ProbeContext {
  std::string traddr_;
  std::uint32_t nsid_ = 1;
  spdk_nvme_ctrlr* ctrlr_ = nullptr;
  unsigned io_queue_count_ = 0;
};

std::mutex g_spdk_mutex;
std::unordered_map<std::string, std::unique_ptr<SpdkDevice>> g_spdk_devices;
std::unordered_map<std::string, std::unique_ptr<SpdkController>>
    g_spdk_controllers;

absl::StatusOr<ParsedPath> ParsePath(std::string_view path) {
  if (!path.starts_with(kSpdkPrefix)) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "SPDK path must start with spdk://");
  }
  std::string_view body = path.substr(kSpdkPrefix.size());
  if (body.empty()) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "SPDK path is missing PCI address");
  }
  std::uint32_t nsid = 1;
  const std::size_t slash = body.find('/');
  std::string_view address = body.substr(0, slash);
  if (slash != std::string_view::npos) {
    std::string_view ns = body.substr(slash + 1);
    if (ns.empty()) {
      return absl::Status(absl::StatusCode::kInvalidArgument,
                          "SPDK namespace id is empty");
    }
    const auto parsed = std::from_chars(ns.data(), ns.data() + ns.size(), nsid);
    if (parsed.ec != std::errc{} || parsed.ptr != ns.data() + ns.size() ||
        nsid == 0) {
      return absl::Status(absl::StatusCode::kInvalidArgument,
                          "invalid SPDK namespace id");
    }
  }
  if (address.empty() || address.size() >= SPDK_NVMF_TRADDR_MAX_LEN) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "invalid SPDK PCI address");
  }
  ParsedPath result;
  result.traddr_ = std::string(address);
  result.nsid_ = nsid;
  result.canonical_ = std::string(kSpdkPrefix) + result.traddr_ + "/" +
                      std::to_string(result.nsid_);
  return result;
}

bool ProbeCallback(void* context, const spdk_nvme_transport_id* trid,
                   spdk_nvme_ctrlr_opts* options) {
  auto* probe = static_cast<ProbeContext*>(context);
  if (probe->traddr_ != trid->traddr) {
    return false;
  }
  options->num_io_queues = std::max(options->num_io_queues, 16U);
  options->io_queue_size = std::max(options->io_queue_size, 256U);
  options->io_queue_requests = std::max(options->io_queue_requests, 512U);
  return true;
}

void AttachCallback(void* context, const spdk_nvme_transport_id* trid,
                    spdk_nvme_ctrlr* ctrlr,
                    const spdk_nvme_ctrlr_opts* options) {
  auto* probe = static_cast<ProbeContext*>(context);
  if (probe->traddr_ == trid->traddr) {
    probe->ctrlr_ = ctrlr;
    probe->io_queue_count_ = options->num_io_queues;
  }
}

// The controller is either unpublished or protected by sync_mutex_.
absl::Status EnsureMetadataQpair(SpdkController& controller) {
  if (controller.sync_qpair_ == nullptr) {
    controller.sync_qpair_ =
        spdk_nvme_ctrlr_alloc_io_qpair(controller.ctrlr_, nullptr, 0);
    if (controller.sync_qpair_ == nullptr) {
      return absl::ResourceExhaustedError(
          "SPDK failed to allocate metadata I/O qpair");
    }
  }
  return absl::OkStatus();
}

absl::StatusOr<SpdkDevice*> GetDevice(std::string_view path) {
  FreezeIoBackends();
  if (!SpdkStorageEnabled())
    return absl::FailedPreconditionError("SPDK storage is disabled");
  auto parsed = ParsePath(path);
  if (!parsed.ok()) {
    return parsed.status();
  }
  std::lock_guard<std::mutex> lock(g_spdk_mutex);
  auto existing = g_spdk_devices.find(parsed->canonical_);
  if (existing != g_spdk_devices.end()) {
    return existing->second.get();
  }
  absl::Status initialized = EnsureDpdkEnvironment();
  if (!initialized.ok()) {
    return initialized;
  }

  SpdkController* controller = nullptr;
  auto known = g_spdk_controllers.find(parsed->traddr_);
  if (known != g_spdk_controllers.end()) {
    controller = known->second.get();
  } else {
    spdk_nvme_transport_id trid{};
    trid.trtype = SPDK_NVME_TRANSPORT_PCIE;
    std::snprintf(trid.trstring, sizeof(trid.trstring), "%s", "PCIE");
    std::snprintf(trid.traddr, sizeof(trid.traddr), "%s",
                  parsed->traddr_.c_str());
    ProbeContext context{.traddr_ = parsed->traddr_, .nsid_ = parsed->nsid_};
    if (spdk_nvme_probe(&trid, &context, ProbeCallback, AttachCallback,
                        nullptr) != 0 ||
        context.ctrlr_ == nullptr) {
      return absl::Status(
          absl::StatusCode::kNotFound,
          "SPDK could not attach NVMe controller " + parsed->traddr_);
    }
    auto attached = std::make_unique<SpdkController>();
    attached->traddr_ = parsed->traddr_;
    attached->ctrlr_ = context.ctrlr_;
    attached->io_queue_count_ = context.io_queue_count_;
    auto status = EnsureMetadataQpair(*attached);
    if (!status.ok()) return status;
    controller = attached.get();
    g_spdk_controllers.emplace(parsed->traddr_, std::move(attached));
  }

  spdk_nvme_ns* ns = spdk_nvme_ctrlr_get_ns(controller->ctrlr_, parsed->nsid_);
  if (ns == nullptr || !spdk_nvme_ns_is_active(ns)) {
    return absl::Status(
        absl::StatusCode::kNotFound,
        "SPDK NVMe namespace is not active: " + parsed->canonical_);
  }
  const std::uint32_t sector_size = spdk_nvme_ns_get_sector_size(ns);
  if (sector_size == 0 || (sector_size & (sector_size - 1)) != 0) {
    return absl::Status(absl::StatusCode::kFailedPrecondition,
                        "SPDK namespace reports invalid sector size");
  }
  auto device = std::make_unique<SpdkDevice>();
  device->path_ = parsed->canonical_;
  device->traddr_ = parsed->traddr_;
  device->nsid_ = parsed->nsid_;
  device->controller_ = controller;
  device->ns_ = ns;
  device->sector_size_ = sector_size;
  device->sector_shift_ = std::countr_zero(sector_size);
  device->size_bytes_ = spdk_nvme_ns_get_size(ns);
  SpdkDevice* raw = device.get();
  g_spdk_devices.emplace(parsed->canonical_, std::move(device));
  return raw;
}

struct SyncCompletion {
  bool done_ = false;
  bool error_ = false;
};

void CompleteSync(void* context, const spdk_nvme_cpl* completion) {
  auto* result = static_cast<SyncCompletion*>(context);
  result->error_ = spdk_nvme_cpl_is_error(completion);
  result->done_ = true;
}

absl::Status SubmitSync(SpdkDevice& device, void* buffer, std::size_t bytes,
                        std::uint64_t offset, bool write, bool flush) {
  if (bytes == 0) {
    return absl::OkStatus();
  }
  if (((offset | bytes) & (device.sector_size_ - 1)) != 0 ||
      offset > device.size_bytes_ || bytes > device.size_bytes_ - offset) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "unaligned or out-of-range SPDK I/O");
  }
  const std::uint64_t lba = offset >> device.sector_shift_;
  const std::uint32_t lba_count =
      static_cast<std::uint32_t>(bytes >> device.sector_shift_);
  SpdkController& controller = *device.controller_;
  if (controller.sync_qpair_ == nullptr) {
    return absl::Status(absl::StatusCode::kFailedPrecondition,
                        "SPDK metadata qpair has already been released");
  }
  SyncCompletion completion;
  int rc =
      write
          ? spdk_nvme_ns_cmd_write(device.ns_, controller.sync_qpair_, buffer,
                                   lba, lba_count, CompleteSync, &completion, 0)
          : spdk_nvme_ns_cmd_read(device.ns_, controller.sync_qpair_, buffer,
                                  lba, lba_count, CompleteSync, &completion, 0);
  if (rc != 0) {
    return absl::Status(absl::StatusCode::kUnavailable,
                        "SPDK metadata I/O submission failed");
  }
  while (!completion.done_) {
    if (spdk_nvme_qpair_process_completions(controller.sync_qpair_, 0) < 0) {
      return absl::Status(absl::StatusCode::kUnavailable,
                          "SPDK metadata qpair failed");
    }
  }
  if (completion.error_) {
    return absl::Status(absl::StatusCode::kDataLoss,
                        "SPDK metadata I/O completion failed");
  }
  if (!write || !flush) {
    return absl::OkStatus();
  }
  completion = {};
  rc = spdk_nvme_ns_cmd_flush(device.ns_, controller.sync_qpair_, CompleteSync,
                              &completion);
  if (rc != 0) {
    return absl::Status(absl::StatusCode::kUnavailable,
                        "SPDK metadata flush submission failed");
  }
  while (!completion.done_) {
    if (spdk_nvme_qpair_process_completions(controller.sync_qpair_, 0) < 0) {
      return absl::Status(absl::StatusCode::kUnavailable,
                          "SPDK metadata flush qpair failed");
    }
  }
  return completion.error_
             ? absl::Status(absl::StatusCode::kDataLoss,
                            "SPDK metadata flush completion failed")
             : absl::OkStatus();
}

}  // namespace

bool IsSpdkStoragePath(std::string_view path) noexcept {
  return path.starts_with(kSpdkPrefix);
}

absl::StatusOr<SpdkStorageDeviceInfo> ProbeSpdkStorage(std::string_view path) {
  auto device = GetDevice(path);
  if (!device.ok()) {
    return device.status();
  }
  // Discovery survives a runtime restart, but the previous startup handed
  // its queue budget to workers. Only an explicit probe starts a new phase.
  // Worker opens also use GetDevice and must never recreate this queue.
  auto& controller = *(*device)->controller_;
  std::lock_guard<std::mutex> lock(controller.sync_mutex_);
  auto status = EnsureMetadataQpair(controller);
  if (!status.ok()) return status;
  return SpdkStorageDeviceInfo{
      .io_alignment_ = (*device)->sector_size_,
      .size_bytes_ = (*device)->size_bytes_,
      .controller_id_ = (*device)->controller_->traddr_,
      .io_queue_count_ = (*device)->controller_->io_queue_count_};
}

void ReleaseSpdkStorageMetadataQpairs() noexcept {
  std::lock_guard<std::mutex> lock(g_spdk_mutex);
  for (auto& [_, controller] : g_spdk_controllers) {
    std::lock_guard<std::mutex> controller_lock(controller->sync_mutex_);
    if (controller->sync_qpair_ != nullptr) {
      spdk_nvme_ctrlr_free_io_qpair(controller->sync_qpair_);
      controller->sync_qpair_ = nullptr;
    }
  }
}

namespace spdk::sync {

absl::Status Read(std::string_view path, std::span<std::byte> output,
                  std::uint64_t offset) {
  auto device = GetDevice(path);
  if (!device.ok()) {
    return device.status();
  }
  void* dma = spdk_dma_zmalloc(output.size(), (*device)->sector_size_, nullptr);
  if (dma == nullptr) {
    return absl::Status(absl::StatusCode::kResourceExhausted,
                        "SPDK metadata DMA allocation failed");
  }
  std::lock_guard<std::mutex> lock((*device)->controller_->sync_mutex_);
  absl::Status status =
      SubmitSync(**device, dma, output.size(), offset, false, false);
  if (status.ok()) {
    std::memcpy(output.data(), dma, output.size());
  }
  spdk_dma_free(dma);
  return status;
}

absl::Status Write(std::string_view path, std::span<const std::byte> input,
                   std::uint64_t offset, bool flush) {
  auto device = GetDevice(path);
  if (!device.ok()) {
    return device.status();
  }
  void* dma = spdk_dma_malloc(input.size(), (*device)->sector_size_, nullptr);
  if (dma == nullptr) {
    return absl::Status(absl::StatusCode::kResourceExhausted,
                        "SPDK metadata DMA allocation failed");
  }
  std::memcpy(dma, input.data(), input.size());
  std::lock_guard<std::mutex> lock((*device)->controller_->sync_mutex_);
  absl::Status status =
      SubmitSync(**device, dma, input.size(), offset, true, flush);
  spdk_dma_free(dma);
  return status;
}

absl::Status ReadDma(std::string_view path, std::span<std::byte> output,
                     std::uint64_t offset) {
  if (output.empty()) return absl::InvalidArgumentError("empty SPDK DMA read");
  auto device = GetDevice(path);
  if (!device.ok()) return device.status();
  std::lock_guard<std::mutex> lock((*device)->controller_->sync_mutex_);
  return SubmitSync(**device, output.data(), output.size(), offset, false,
                    false);
}

absl::Status WriteDma(std::string_view path, std::span<const std::byte> input,
                      std::uint64_t offset, bool flush) {
  if (input.empty()) return absl::InvalidArgumentError("empty SPDK DMA write");
  auto device = GetDevice(path);
  if (!device.ok()) return device.status();
  std::lock_guard<std::mutex> lock((*device)->controller_->sync_mutex_);
  return SubmitSync(**device, const_cast<std::byte*>(input.data()),
                    input.size(), offset, true, flush);
}

}  // namespace spdk::sync

void* AllocateStorageBuffer(std::size_t bytes, std::size_t alignment) noexcept {
  FreezeIoBackends();
  if (!SpdkStorageEnabled())
    return ::operator new[](bytes, std::align_val_t(alignment), std::nothrow);
  if (!EnsureDpdkEnvironment().ok()) return nullptr;
  return spdk_dma_zmalloc(bytes, alignment, nullptr);
}

void FreeStorageBuffer(void* buffer, std::size_t alignment) noexcept {
  if (SpdkStorageEnabled())
    spdk_dma_free(buffer);
  else
    ::operator delete[](buffer, std::align_val_t(alignment));
}

void SpdkBackend::CompleteAsync(void* context,
                                const spdk_nvme_cpl* completion) {
  auto* tag = static_cast<IoCompletion*>(context);
  const int result =
      spdk_nvme_cpl_is_error(completion) ? -EIO : tag->success_result_;
  Worker* worker = ThisWorker().self_;
  assert(worker != nullptr);
  SpdkBackend* backend = &worker->StorageBackend<Worker>::spdk_;
  // Complete may resubmit this tag or destroy it. Read its result first and
  // never access caller-owned state after dispatching the terminal completion.
  backend->CompleteRequest(tag, result);
}

SpdkBackend::~SpdkBackend() { Shutdown(); }

void SpdkBackend::CompleteRequest(IoCompletion* tag, int result) {
  assert(outstanding_ != 0);
  --outstanding_;
  tag->Complete(*worker_, result, 0);
}

absl::Status SpdkBackend::Init(Worker* worker) {
  if (worker == nullptr || &worker->StorageBackend<Worker>::spdk_ != this) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "SPDK storage backend must be owned by its worker");
  }
  worker_ = worker;
  return absl::OkStatus();
}

void SpdkBackend::Shutdown() {
  if (worker_ == nullptr) {
    return;
  }
  while (HasOutstanding()) {
    Poll();
  }
  for (ControllerChannel& channel : channels_) {
    if (channel.qpair_ != nullptr) {
      spdk_nvme_ctrlr_free_io_qpair(channel.qpair_);
      channel.qpair_ = nullptr;
    }
  }
  files_.clear();
  channels_.clear();
  pending_completions_.clear();
  next_poll_channel_ = 0;
  channel_generation_ = 0;
  // Keep dispatch on SPDK until every completion and any resubmission from
  // its callback has drained; only then retire this backend.
  worker_ = nullptr;
}

absl::Status SpdkBackend::RegisterFixedFiles(unsigned count) {
  if (worker_ == nullptr || count == 0 || !files_.empty()) {
    return absl::Status(absl::StatusCode::kFailedPrecondition,
                        "invalid SPDK fixed-file table registration");
  }
  files_.resize(count);
  return absl::OkStatus();
}

absl::Status SpdkBackend::RegisterBuffers(std::span<const iovec> buffers) {
  if (worker_ == nullptr || buffers.empty()) {
    return absl::Status(absl::StatusCode::kFailedPrecondition,
                        "invalid SPDK DMA-buffer registration");
  }
  for (const iovec& buffer : buffers) {
    if (buffer.iov_base == nullptr || buffer.iov_len == 0 ||
        spdk_vtophys(buffer.iov_base, nullptr) == SPDK_VTOPHYS_ERROR) {
      return absl::Status(absl::StatusCode::kInvalidArgument,
                          "storage buffer is not SPDK DMA addressable");
    }
  }
  return absl::OkStatus();
}

SpdkBackend::OpenFile* SpdkBackend::Lookup(FixedFile file) {
  return file.index_ < files_.size() && files_[file.index_].qpair_ != nullptr
             ? &files_[file.index_]
             : nullptr;
}

absl::Status SpdkBackend::SubmitOpenDirect(std::string_view path, int flags,
                                           mode_t, FixedFile file,
                                           IoCompletion* tag) {
  if ((flags & O_RDWR) == 0 || file.index_ >= files_.size() || tag == nullptr) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "invalid SPDK open request");
  }
  auto device = GetDevice(path);
  if (!device.ok()) {
    return device.status();
  }
  OpenFile& opened = files_[file.index_];
  if (opened.qpair_ != nullptr) {
    return absl::Status(absl::StatusCode::kAlreadyExists,
                        "SPDK fixed file is already open");
  }
  SpdkController* controller = (*device)->controller_;
  auto channel = std::find_if(channels_.begin(), channels_.end(),
                              [controller](const ControllerChannel& candidate) {
                                return candidate.controller_ == controller;
                              });
  if (channel == channels_.end()) {
    spdk_nvme_qpair* qpair =
        spdk_nvme_ctrlr_alloc_io_qpair(controller->ctrlr_, nullptr, 0);
    if (qpair == nullptr) {
      return absl::Status(absl::StatusCode::kResourceExhausted,
                          "SPDK failed to allocate worker I/O qpair");
    }
    channels_.push_back(ControllerChannel{
        .controller_ = controller, .qpair_ = qpair, .open_files_ = 0});
    ++channel_generation_;
    channel = std::prev(channels_.end());
  }
  opened.device_ = *device;
  opened.qpair_ = channel->qpair_;
  opened.channel_index_ = static_cast<std::size_t>(channel - channels_.begin());
  ++channel->open_files_;
  // The coroutine awaitable stores its continuation only after this submit
  // method returns.  Defer even immediately completed operations until Poll().
  pending_completions_.emplace_back(tag, 0);
  return absl::OkStatus();
}

absl::Status SpdkBackend::SubmitCloseDirect(FixedFile file, IoCompletion* tag) {
  OpenFile* opened = Lookup(file);
  if (opened == nullptr || tag == nullptr || outstanding_ != 0) {
    return absl::Status(absl::StatusCode::kFailedPrecondition,
                        "invalid or busy SPDK close request");
  }
  const std::size_t index = opened->channel_index_;
  ControllerChannel& channel = channels_[index];
  assert(channel.qpair_ == opened->qpair_ && channel.open_files_ != 0);
  if (--channel.open_files_ == 0) {
    spdk_nvme_ctrlr_free_io_qpair(channel.qpair_);
    channels_.erase(channels_.begin() + index);
    ++channel_generation_;
    // Close is the only operation that shifts existing channel indices;
    // ordinary submissions use the cached index without a controller search.
    for (OpenFile& other : files_) {
      if (other.qpair_ != nullptr && other.channel_index_ > index) {
        --other.channel_index_;
      }
    }
    if (channels_.empty()) {
      next_poll_channel_ = 0;
    } else if (next_poll_channel_ >= channels_.size()) {
      next_poll_channel_ %= channels_.size();
    }
  }
  *opened = {};
  pending_completions_.emplace_back(tag, 0);
  return absl::OkStatus();
}

absl::Status SpdkBackend::SubmitIo(FixedFile file, void* buffer,
                                   std::size_t bytes, std::uint64_t offset,
                                   bool write, IoCompletion* tag) {
  OpenFile* opened = Lookup(file);
  if (opened == nullptr || buffer == nullptr || bytes == 0 || tag == nullptr) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "invalid SPDK I/O request");
  }
  auto* device = static_cast<SpdkDevice*>(opened->device_);
  const std::uint32_t sector = device->sector_size_;
  const unsigned sector_shift = device->sector_shift_;
  if (bytes > static_cast<std::size_t>(std::numeric_limits<int>::max()) ||
      ((offset | bytes) & (sector - 1)) != 0 ||
      (bytes >> sector_shift) > std::numeric_limits<std::uint32_t>::max() ||
      offset > device->size_bytes_ || bytes > device->size_bytes_ - offset) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "invalid SPDK I/O range or alignment");
  }
  const PendingIo request{
      .tag_ = tag,
      .buffer_ = buffer,
      .lba_ = offset >> sector_shift,
      .count_ = static_cast<std::uint32_t>(bytes >> sector_shift),
      .file_ = file,
      .operation_ =
          write ? PendingIo::Operation::kWrite : PendingIo::Operation::kRead};
  tag->success_result_ = static_cast<int>(bytes);
  // Reuse the lookup needed for validation on the ordinary submission path;
  // only a deferred retry needs to resolve the saved file index again.
  return SubmitOrDefer(request, device->ns_, opened->channel_index_);
}

absl::Status SpdkBackend::SubmitReadFixed(FixedFile file,
                                          const FixedBuffer& buffer,
                                          std::uint64_t offset,
                                          IoCompletion* tag) {
  return SubmitIo(file, buffer.data_, buffer.size_, offset, false, tag);
}

absl::Status SpdkBackend::SubmitRead(FixedFile file,
                                     std::span<std::byte> buffer,
                                     std::uint64_t offset, IoCompletion* tag) {
  return SubmitIo(file, buffer.data(), buffer.size(), offset, false, tag);
}

absl::Status SpdkBackend::SubmitWrite(FixedFile file,
                                      std::span<const std::byte> buffer,
                                      std::uint64_t offset, IoCompletion* tag) {
  return SubmitIo(file, const_cast<std::byte*>(buffer.data()), buffer.size(),
                  offset, true, tag);
}

absl::Status SpdkBackend::SubmitWriteFixed(FixedFile file,
                                           const FixedBuffer& buffer,
                                           std::uint64_t offset,
                                           IoCompletion* tag) {
  return SubmitIo(file, buffer.data_, buffer.size_, offset, true, tag);
}

absl::Status SpdkBackend::SubmitFdatasync(FixedFile file, IoCompletion* tag) {
  OpenFile* opened = Lookup(file);
  if (opened == nullptr || tag == nullptr) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "invalid SPDK flush request");
  }
  auto* device = static_cast<SpdkDevice*>(opened->device_);
  tag->success_result_ = 0;
  const auto* data = spdk_nvme_ctrlr_get_data(device->controller_->ctrlr_);
  if (!data->vwc.present) {
    // NVMe defines FLUSH as a no-op without a volatile write cache. Its scope
    // is writes completed before submission, not still-outstanding I/O; callers
    // must await their data writes before submitting a durability barrier.
    // Preserve deferred completion: the awaitable installs its continuation
    // after submit returns. Concurrent reads do not require a hardware round
    // trip.
    pending_completions_.emplace_back(tag, 0);
    return absl::OkStatus();
  }
  const PendingIo request{
      .tag_ = tag, .file_ = file, .operation_ = PendingIo::Operation::kFlush};
  return SubmitOrDefer(request, device->ns_, opened->channel_index_);
}

int SpdkBackend::TrySubmit(const PendingIo& request, spdk_nvme_ns* ns,
                           spdk_nvme_qpair* qpair) {
  switch (request.operation_) {
    case PendingIo::Operation::kRead:
      return spdk_nvme_ns_cmd_read(ns, qpair, request.buffer_, request.lba_,
                                   request.count_, CompleteAsync, request.tag_,
                                   0);
    case PendingIo::Operation::kWrite:
      return spdk_nvme_ns_cmd_write(ns, qpair, request.buffer_, request.lba_,
                                    request.count_, CompleteAsync, request.tag_,
                                    0);
    case PendingIo::Operation::kFlush:
      return spdk_nvme_ns_cmd_flush(ns, qpair, CompleteAsync, request.tag_);
  }
  return -EINVAL;
}

absl::Status SpdkBackend::SubmitOrDefer(const PendingIo& request,
                                        spdk_nvme_ns* ns,
                                        std::size_t channel_index) {
  const ControllerChannel& channel = channels_[channel_index];
  if (!channel.pending_.empty()) [[unlikely]] {
    // Preserve submission order even if device capacity has become available
    // since an earlier request joined this qpair's software queue.
    return QueuePending(request, channel_index);
  }
  spdk_nvme_qpair* qpair = channel.qpair_;
  const int rc = TrySubmit(request, ns, qpair);
  if (rc == 0) [[likely]] {
    ++outstanding_;
    return absl::OkStatus();
  }
  if (rc == -ENOMEM && spdk_nvme_qpair_get_num_outstanding_reqs(qpair) != 0) {
    return QueuePending(request, channel_index);
  }
  return SubmitError(rc);
}

ABSL_ATTRIBUTE_NOINLINE absl::Status SpdkBackend::QueuePending(
    const PendingIo& request, std::size_t channel_index) {
  // SPDK retains nothing when submission fails. Store only unsubmitted
  // arguments here; issued requests use the caller's tag as callback context.
  // Never poll inline: await_suspend has not installed its continuation yet.
  try {
    channels_[channel_index].pending_.push_back(request);
  } catch (const std::bad_alloc&) {
    return PendingAllocationError();
  }
  // Admission, rather than device submission, owns this count. Close, sleep
  // and shutdown must also account for requests waiting for device capacity.
  ++outstanding_;
  return absl::OkStatus();
}

ABSL_ATTRIBUTE_NOINLINE void SpdkBackend::RetryDeferred(
    std::size_t channel_index, unsigned limit, SpdkPollResult& result) {
  const std::size_t generation = channel_generation_;
  for (unsigned submitted = 0; !channels_[channel_index].pending_.empty() &&
                               (limit == 0 || submitted < limit);
       ++submitted) {
    // Callback dispatch below can change channels_ or enqueue another request.
    // Keep values across it, never references into either container.
    const PendingIo request = channels_[channel_index].pending_.front();
    const OpenFile opened = files_[request.file_.index_];
    spdk_nvme_qpair* qpair = channels_[channel_index].qpair_;
    assert(opened.qpair_ == qpair);
    auto* device = static_cast<SpdkDevice*>(opened.device_);
    const int rc = TrySubmit(request, device->ns_, qpair);
    if (rc == -ENOMEM && spdk_nvme_qpair_get_num_outstanding_reqs(qpair) != 0) {
      break;
    }
    // A successful command retains only request.tag_, so its queue storage can
    // be reclaimed immediately. Errors also leave the FIFO before dispatch.
    channels_[channel_index].pending_.pop_front();
    result.did_work_ = true;
    if (rc != 0) {
      // With no in-flight command on this qpair, ENOMEM cannot be cured by
      // waiting for a completion (e.g. an unsplittable oversized request).
      // Surface that failure instead of stranding shutdown forever.
      ++result.completions_;
      CompleteRequest(request.tag_, rc);
      if (channel_generation_ != generation) return;
    }
  }
}

SpdkPollResult SpdkBackend::Poll(unsigned max_completions) {
  assert(worker_ == nullptr || ThisWorker().self_ == worker_);
  SpdkPollResult result;
  if (!pending_completions_.empty()) {
    std::vector<std::pair<IoCompletion*, int>> completions;
    completions.swap(pending_completions_);
    for (const auto& [tag, result] : completions) {
      tag->Complete(*worker_, result, 0);
    }
    result.did_work_ = true;
    result.completions_ = static_cast<std::uint32_t>(completions.size());
  }
  const std::size_t channel_count = channels_.size();
  const std::size_t generation = channel_generation_;
  // Keep this pass's origin fixed while advancing the next-pass cursor below.
  // Using the mutable cursor in the index skips channels (with six channels,
  // two qpairs can remain unpolled forever and stall reads or flushes).
  const std::size_t first_channel = next_poll_channel_;
  for (std::size_t visited = 0; visited < channel_count; ++visited) {
    const std::size_t index = (first_channel + visited) % channel_count;
    const unsigned remaining =
        max_completions == 0 ? 0
                             : (result.completions_ >= max_completions
                                    ? 0
                                    : max_completions - result.completions_);
    if (max_completions != 0 && remaining == 0) {
      next_poll_channel_ = index;
      break;
    }
    spdk_nvme_qpair* qpair = channels_[index].qpair_;
    next_poll_channel_ = (index + 1) % channel_count;
    const int32_t completed =
        spdk_nvme_qpair_process_completions(qpair, remaining);
    if (completed > 0) {
      result.did_work_ = true;
      result.completions_ += static_cast<std::uint32_t>(completed);
    }
    // Caller callbacks can open or close files, moving channels_ or deleting
    // this qpair. SPDK defers a callback's qpair free until its poll returns;
    // resume our traversal on the next pass using the updated channel table.
    if (channel_generation_ != generation) break;
    if (!channels_[index].pending_.empty()) [[unlikely]] {
      RetryDeferred(index, max_completions, result);
      if (channel_generation_ != generation) break;
    }
  }
  return result;
}

}  // namespace bycorf

#endif  // BYCORF_KERNEL_BYPASS
