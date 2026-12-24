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

#ifndef BYCORF_RUNTIME_COROUTINE_FRAME_POOL_H_
#define BYCORF_RUNTIME_COROUTINE_FRAME_POOL_H_

#include <array>
#include <cstddef>
#include <cstdint>
#include <new>

namespace bycorf {

// Payload capacity per creating thread. TLSF descriptors are additional.
inline constexpr unsigned kDefaultCoroutineFramePoolMiB = 8;

// True if the nonempty arena and its range descriptors are representable.
bool IsValidCoroutineFramePoolMiB(unsigned mib) noexcept;

}  // namespace bycorf

namespace bycorf::detail {

// The frame payload belongs to the creating thread's arena until returned,
// even when another worker destroys the Task after the creator has exited.
class CoroutineFramePool {
  struct Arena;
  struct alignas(std::max_align_t) Block {
    union {
      Arena* owner;
      std::uint32_t remote_units;
    };
    Block* next;
  };

  // A raw allocation has no Block header. Its cutoff must stay identical
  // across threads, including a receiver with a different arena capacity.
  static constexpr std::size_t kRawThreshold = 4 * 1024 * 1024;
  static constexpr unsigned kClasses = 64;
  static constexpr std::uint32_t Units(std::size_t bytes) noexcept {
    return (bytes + sizeof(Block) + kUnit - 1) / kUnit;
  }

 public:
  static constexpr std::size_t kUnit = 128;
  static_assert(kUnit % alignof(Block) == 0);

  CoroutineFramePool() = default;
  CoroutineFramePool(const CoroutineFramePool&) = delete;
  CoroutineFramePool& operator=(const CoroutineFramePool&) = delete;
  ~CoroutineFramePool();

  // Configure before the first frame. An existing arena may still own
  // suspended tasks, so only an unchanged capacity is accepted afterwards.
  bool Configure(unsigned mib) noexcept;

  // Best-effort, owner-thread startup hint. Leaves an unused pool lazy and
  // preserves every existing frame, including roots queued before Run().
  void Prefault() noexcept;

  // A hit only changes the local list. The range stays reserved in TLSF
  // until a different size needs the space.
  void* Allocate(std::size_t requested) {
    if (requested > kRawThreshold - sizeof(Block)) [[unlikely]]
      return ::operator new(requested);
    const auto units = Units(requested);
    if (units <= kClasses && recent_[units - 1]) [[likely]] {
      ++live_;
      return Pop(units) + 1;
    }
    return AllocateCold(requested, units);
  }

  // Sized delete supplies the original request. Only a remote release has
  // to save the size for a later drain by the arena owner.
  void Release(void* frame, std::size_t requested) noexcept {
    if (!frame || requested > kRawThreshold - sizeof(Block)) [[unlikely]] {
      ::operator delete(frame);
      return;
    }
    auto* block = static_cast<Block*>(frame) - 1;
    const auto units = Units(requested);
    if (block->owner == arena_ && arena_ && units <= kClasses) [[likely]] {
      Push(block, units);
      return;
    }
    ReleaseCold(block, units);
  }

 private:
  void Push(Block* block, std::uint32_t units) noexcept {
    --live_;
    auto*& head = recent_[units - 1];
    block->next = head;
    head = block;
    nonempty_ |= std::uint64_t{1} << (units - 1);
  }

  Block* Pop(std::uint32_t units) noexcept {
    auto*& head = recent_[units - 1];
    auto* block = head;
    head = block->next;
    if (!head) nonempty_ &= ~(std::uint64_t{1} << (units - 1));
    return block;
  }

  void* AllocateCold(std::size_t requested, std::uint32_t units);
  void ReleaseCold(Block* block, std::uint32_t units) noexcept;
  void Drain() noexcept;

  Arena* arena_ = nullptr;
  std::uint32_t live_ = 0;
  unsigned capacity_mib_ = kDefaultCoroutineFramePoolMiB;
  std::uint64_t nonempty_ = 0;
  std::array<Block*, kClasses> recent_{};
};

inline thread_local CoroutineFramePool g_coroutine_frame_pool;

// Under AddressSanitizer, bypass the pool so every frame is an individual
// allocation: use-after-free and double-destroy of coroutine frames then
// produce precise reports instead of silent pool-recycled corruption.
#if !defined(BYCORF_ASAN) && defined(__SANITIZE_ADDRESS__)
#define BYCORF_ASAN 1
#endif
#if !defined(BYCORF_ASAN) && defined(__has_feature)
#if __has_feature(address_sanitizer)
#define BYCORF_ASAN 1
#endif
#endif
#if defined(BYCORF_ASAN)
inline void* AllocateCoroutineFrame(std::size_t size) {
  return ::operator new(size);
}

inline void ReleaseCoroutineFrame(void* frame, std::size_t) noexcept {
  ::operator delete(frame);
}
#else
inline void* AllocateCoroutineFrame(std::size_t size) {
  return g_coroutine_frame_pool.Allocate(size);
}

inline void ReleaseCoroutineFrame(void* frame, std::size_t size) noexcept {
  g_coroutine_frame_pool.Release(frame, size);
}
#endif

}  // namespace bycorf::detail

#endif  // BYCORF_RUNTIME_COROUTINE_FRAME_POOL_H_
