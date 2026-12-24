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

#include "bycorf/runtime/coroutine_frame_pool.h"

#include <sys/mman.h>
#include <unistd.h>

#include <atomic>
#include <bit>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <span>
#include <type_traits>

#include "bycorf/base/tlsf_range_allocator.h"

namespace bycorf {
namespace {
constexpr std::size_t kMiB = 1024 * 1024;
}  // namespace

namespace detail {

struct alignas(std::max_align_t) CoroutineFramePool::Arena {
  static inline Block closed{};
  std::byte* const storage;
  TlsfRangeAllocator ranges;
  // Only the owner touches pending. Remote threads publish a detached block
  // once, then stop accessing both the block and its arena.
  Block* pending = nullptr;
  std::atomic<Block*> returned{nullptr};
  std::atomic<std::uint32_t> detached_refs{0};

  using Metadata = TlsfRangeAllocator::Metadata;

  // One allocation keeps the payload and the descriptors alive through
  // detached returns. Only descriptors need construction before first use.
  static Arena* Create(std::size_t bytes) noexcept {
    static_assert(kMiB % kUnit == 0 && kMiB % alignof(Metadata) == 0);
    static_assert(sizeof(Arena) % alignof(Block) == 0);
    static_assert(sizeof(Arena) <= kMiB);
    const auto units = bytes / kUnit;
    auto* base = static_cast<std::byte*>(::operator new(
        sizeof(Arena) + bytes + units * sizeof(Metadata), std::nothrow));
    if (!base) return nullptr;
    auto* data = base + sizeof(Arena);
    auto* metadata = ::new (data + bytes) Metadata[units];
    return ::new (base) Arena(data, {metadata, units});
  }

  Arena(std::byte* data, std::span<Metadata> metadata) : storage(data) {
    if (!ranges.Init(metadata)) std::abort();
  }

  void ReturnRange(Block* b, std::uint32_t units) noexcept {
    const auto offset = (reinterpret_cast<std::uintptr_t>(b) -
                         reinterpret_cast<std::uintptr_t>(storage)) /
                        kUnit;
    ranges.Free({static_cast<std::uint32_t>(offset), units});
  }

  // Only the owner updates live and the range allocator. At owner exit,
  // transfer lifetime accounting to the outstanding frames and one teardown
  // reference before publishing closed. Late returners only drop a reference.
  void Detach(std::uint32_t live) noexcept {
    detached_refs.store(live + 1, std::memory_order_relaxed);
    auto* b = returned.exchange(&closed, std::memory_order_acq_rel);
    std::uint32_t released = 1;
    while (pending) {
      ++released;
      pending = pending->next;
    }
    while (b) {
      ++released;
      b = b->next;
    }
    DropDetached(released);
  }

  void DropDetached(std::uint32_t count) noexcept {
    if (detached_refs.fetch_sub(count, std::memory_order_acq_rel) == count) {
      static_assert(std::is_trivially_destructible_v<Metadata>);
      this->~Arena();
      ::operator delete(this);
    }
  }

  void ReturnRemote(Block* b) noexcept {
    auto* head = returned.load(std::memory_order_acquire);
    while (head != &closed) {
      b->next = head;
      if (returned.compare_exchange_weak(head, b, std::memory_order_acq_rel,
                                         std::memory_order_acquire))
        return;
    }
    DropDetached(1);
  }
};

bool CoroutineFramePool::Configure(unsigned mib) noexcept {
  if (!IsValidCoroutineFramePoolMiB(mib)) return false;
  if (arena_) return capacity_mib_ == mib;
  capacity_mib_ = mib;
  return true;
}

CoroutineFramePool::~CoroutineFramePool() {
  if (arena_) arena_->Detach(live_);
}

void CoroutineFramePool::Prefault() noexcept {
#ifdef MADV_POPULATE_WRITE
  if (!arena_) return;
  // Service roots may already occupy any part of the arena. Ask the kernel
  // for writable mappings without storing into live frames or free lists.
  // This shifts first-touch cost to startup at the expense of idle RSS.
  const auto page_size = ::sysconf(_SC_PAGESIZE);
  if (page_size <= 0) return;
  const auto start = reinterpret_cast<std::uintptr_t>(arena_->storage);
  const auto prefix = start % static_cast<std::size_t>(page_size);
  // Older kernels, unavailable memory and partial population all leave the
  // original mapping usable. Remaining pages fault in normally on demand.
  (void)::madvise(reinterpret_cast<void*>(start - prefix),
                  capacity_mib_ * kMiB + prefix, MADV_POPULATE_WRITE);
#endif
}

void CoroutineFramePool::ReleaseCold(Block* block,
                                     std::uint32_t units) noexcept {
  auto* owner = block->owner;
  if (!owner) {
    ::operator delete(block);
  } else if (owner != arena_) {
    block->remote_units = units;
    owner->ReturnRemote(block);
  } else {
    --live_;
    owner->ReturnRange(block, units);
  }
}

void CoroutineFramePool::Drain() noexcept {
  // Keep a burst of cross-worker destruction off a single allocation's
  // critical path. Undrained returns still count as live through detach.
  auto*& pending = arena_->pending;
  if (!pending && arena_->returned.load(std::memory_order_relaxed))
    pending = arena_->returned.exchange(nullptr, std::memory_order_acquire);
  for (unsigned i = 0; pending && i < 16; ++i) {
    auto* block = pending;
    pending = block->next;
    const auto units = block->remote_units;
    block->owner = arena_;
    if (units <= kClasses)
      Push(block, units);
    else
      ReleaseCold(block, units);
  }
}

void* CoroutineFramePool::AllocateCold(std::size_t requested,
                                       std::uint32_t units) {
  if (!arena_) arena_ = Arena::Create(capacity_mib_ * kMiB);
  if (arena_) {
    Drain();
    if (units <= kClasses && recent_[units - 1]) {
      ++live_;
      return Pop(units) + 1;
    }
    auto range = arena_->ranges.Allocate(units);
    // Reclaim large cached ranges first, with a fixed work limit. Flushing
    // thousands of idle frames on a single miss would stall the whole worker.
    for (unsigned i = 0; !range && nonempty_ && i < 16; ++i) {
      const auto victim = std::bit_width(nonempty_);
      auto* block = Pop(victim);
      arena_->ReturnRange(block, victim);
      range = arena_->ranges.Allocate(units);
    }
    if (range) {
      void* start = arena_->storage + range.offset * kUnit;
      ++live_;
      return ::new (start) Block{{arena_}, nullptr} + 1;
    }
  }
  // Synchronous frame creation cannot wait for space. A null owner makes
  // an overflow allocation safe to destroy on any thread.
  return ::new (::operator new(requested + sizeof(Block)))
             Block{{nullptr}, nullptr} +
         1;
}
}  // namespace detail

bool IsValidCoroutineFramePoolMiB(unsigned mib) noexcept {
  // Reserve one MiB of size_t headroom for the arena header as well as
  // checking TLSF's 32-bit unit count before multiplying by the capacity.
  constexpr auto units = kMiB / detail::CoroutineFramePool::kUnit;
  constexpr auto bytes = kMiB + units * sizeof(TlsfRangeAllocator::Metadata);
  return mib > 0 && mib <= TlsfRangeAllocator::kMaxCapacity / units &&
         mib <= (std::numeric_limits<std::size_t>::max() - kMiB) / bytes;
}
}  // namespace bycorf
