/*
 * Copyright (C) 2026 EloqData Inc.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *     https://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <gtest/gtest.h>
#include <sys/resource.h>
#include <unistd.h>

#include <barrier>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

#include "bycorf/base/tlsf_range_allocator.h"
#include "bycorf/runtime/task.h"

namespace {
std::coroutine_handle<> pending;
unsigned live = 0;
unsigned background_registrations = 0;
unsigned forgotten = 0;
struct Lifetime {
  Lifetime() { ++live; }
  ~Lifetime() { --live; }
};
struct Suspend {
  bool await_ready() const noexcept { return false; }
  void await_suspend(std::coroutine_handle<> handle) noexcept {
    pending = handle;
  }
  void await_resume() const noexcept {}
};
using bycorf::Task;
Task<std::uint64_t> Leaf(std::uint64_t value) { co_return value; }
Task<std::uint64_t> Sequential(unsigned count) {
  Lifetime lifetime;
  std::uint64_t sum = 0;
  for (unsigned i = 0; i < count; ++i) sum += co_await Leaf(i);
  co_return sum;
}
Task<std::uint64_t> Nested(unsigned depth) {
  Lifetime lifetime;
  if (depth == 0) co_return 1;
  co_return 1 + co_await Nested(depth - 1);
}
Task<std::unique_ptr<unsigned>> Delayed(unsigned value) {
  Lifetime lifetime;
  co_await Suspend{};
  co_return std::make_unique<unsigned>(value);
}
Task<std::uint64_t> Mixed() {
  Lifetime lifetime;
  std::uint64_t sum = 0;
  for (unsigned i = 0; i < 20; ++i) {
    sum += co_await Sequential(10000);
    auto value = co_await Delayed(i);
    sum += *value;
  }
  co_return sum;
}
Task<std::uint64_t> CancelledParent() {
  Lifetime lifetime;
  co_return *co_await Delayed(7);
}
bool RunTask(Task<std::uint64_t> task, std::uint64_t expected) {
  auto handle = std::move(task).ReleaseHandle();
  handle.resume();
  while (!handle.done()) {
    if (!pending) {
      handle.destroy();
      return false;
    }
    std::exchange(pending, {}).resume();
  }
  const bool okay = handle.promise().value_ == expected;
  handle.destroy();
  return okay && live == 0 && !pending;
}
class TaskTransfer : public testing::Test {
 protected:
  void SetUp() override {
    pending = {};
    live = background_registrations = forgotten = 0;
    bycorf::MutableCurrentTaskClass() = bycorf::TaskClass::kForeground;
  }
  void TearDown() override {
    EXPECT_EQ(live, 0u);
    EXPECT_FALSE(pending);
    bycorf::MutableCurrentTaskClass() = bycorf::TaskClass::kForeground;
  }
};

TEST(TlsfRangeAllocator, SplitAndCoalesceAcrossBitmapBoundaries) {
  bycorf::TlsfRangeAllocator ranges;
  std::vector<bycorf::TlsfRangeAllocator::Metadata> metadata(4096);
  ASSERT_TRUE(ranges.Init(metadata));
  EXPECT_FALSE(ranges.Allocate(0));
  for (auto size : {1u, 31u, 32u, 33u, 63u, 64u, 65u, 1023u, 1024u}) {
    auto left = ranges.Allocate(size);
    auto middle = ranges.Allocate(1);
    auto right = ranges.Allocate(ranges.free_units());
    ASSERT_TRUE(left && middle && right);
    EXPECT_EQ(ranges.free_units(), 0u);
    ranges.Free(left);
    ranges.Free(right);
    EXPECT_FALSE(ranges.Allocate(ranges.free_units()));
    EXPECT_EQ(ranges.free_units(), 4095u);
    ranges.Free(middle);
    auto all = ranges.Allocate(4096);
    ASSERT_TRUE(all);
    EXPECT_EQ(all.offset, 0u);
    ranges.Free(all);
  }
}

TEST(CoroutineFramePool, BurstsCanReuseMoreThan64FramesOfOneSize) {
  bycorf::detail::CoroutineFramePool pool;
  std::vector<void*> frames;
  for (int i = 0; i < 256; ++i) frames.push_back(pool.Allocate(1912));
  for (auto* frame : frames) pool.Release(frame, 1912);
  for (auto it = frames.rbegin(); it != frames.rend(); ++it) {
    ASSERT_EQ(pool.Allocate(1912), *it);
  }
  for (auto* frame : frames) pool.Release(frame, 1912);
}

TEST(CoroutineFramePool, PrefaultPreservesQueuedRootsAndCachedBlocks) {
  bycorf::detail::CoroutineFramePool pool;
  pool.Prefault();
  constexpr std::size_t bytes = 128 * 1024 + 17;
  auto* root = static_cast<unsigned char*>(pool.Allocate(bytes));
  std::memset(root, 0xab, bytes);
  void* first = pool.Allocate(512);
  void* second = pool.Allocate(512);
  pool.Release(first, 512);
  pool.Release(second, 512);

  pool.Prefault();
  pool.Prefault();
  for (std::size_t i = 0; i < bytes; ++i) ASSERT_EQ(root[i], 0xab);
  EXPECT_EQ(pool.Allocate(512), second);
  EXPECT_EQ(pool.Allocate(512), first);
  pool.Release(first, 512);
  pool.Release(second, 512);
  pool.Release(root, bytes);
}

TEST(CoroutineFramePool, CapacityIsFixedOnFirstUse) {
  bycorf::detail::CoroutineFramePool pool;
  EXPECT_EQ(bycorf::kDefaultCoroutineFramePoolMiB, 8u);
  EXPECT_FALSE(pool.Configure(0));
  EXPECT_FALSE(pool.Configure(UINT32_MAX));
  pool.Prefault();
  ASSERT_TRUE(pool.Configure(1));
  void* frame = pool.Allocate(512);
  EXPECT_FALSE(pool.Configure(2));
  EXPECT_TRUE(pool.Configure(1));
  pool.Release(frame, 512);
}

TEST(CoroutineFramePool, RemoteReleaseUsesCreatorCapacity) {
  using Pool = bycorf::detail::CoroutineFramePool;
  Pool creator;
  Pool receiver;
  ASSERT_TRUE(receiver.Configure(1));
  // Two 3 MiB frames fit in the default arena, but neither fits in the
  // receiver's. Both must return to the creator regardless of its peer.
  constexpr auto bytes = 3 * 1024 * 1024;
  void* first = creator.Allocate(bytes);
  void* second = creator.Allocate(bytes);
  receiver.Release(first, bytes);
  receiver.Release(second, bytes);
  auto* reused = creator.Allocate(bytes);
  EXPECT_TRUE(reused == first || reused == second);
  creator.Release(reused, bytes);
  creator.Release(receiver.Allocate(bytes), bytes);
}

TEST(CoroutineFramePool, CreatorReusesRemoteReturns) {
  bycorf::detail::CoroutineFramePool creator;
  bycorf::detail::CoroutineFramePool receiver;
  receiver.Release(nullptr, 0);
  for (std::size_t bytes = 64; bytes <= 65536; bytes *= 2) {
    void* frame = creator.Allocate(bytes);
    EXPECT_EQ(
        reinterpret_cast<std::uintptr_t>(frame) % alignof(std::max_align_t),
        0u);
    std::memset(frame, 0xab, bytes);
    receiver.Release(frame, bytes);
    void* reused = creator.Allocate(bytes);
    EXPECT_EQ(reused, frame);
    std::memset(reused, 0xcd, bytes);
    creator.Release(reused, bytes);
  }
}

TEST(CoroutineFramePool, CoalescesCachedRangesUnderPressure) {
  constexpr std::size_t mib = 1024 * 1024;
  for (unsigned capacity : {1u, 4u, 8u, 16u}) {
    SCOPED_TRACE(capacity);
    bycorf::detail::CoroutineFramePool pool;
    ASSERT_TRUE(pool.Configure(capacity));
    void* first = pool.Allocate(512);
    void* second = pool.Allocate(1024);
    // Including the header, the first two frames reserve 5 and 9 units.
    // Fill exactly the configured arena with individually poolable frames.
    constexpr auto chunk = mib - 127;
    constexpr auto tail = chunk - 14 * 128;
    std::vector<void*> chunks;
    for (unsigned i = 1; i < capacity; ++i)
      chunks.push_back(pool.Allocate(chunk));
    void* rest = pool.Allocate(tail);
    pool.Release(first, 512);
    pool.Release(second, 1024);
    void* combined = pool.Allocate(1664);
    EXPECT_EQ(combined, first);
    std::memset(combined, 1, 1664);
    pool.Release(combined, 1664);
    pool.Release(rest, tail);
    for (auto* frame : chunks) pool.Release(frame, chunk);
  }
}

TEST(CoroutineFramePool, DetachedOwnerSurvivesConcurrentAndLateReturns) {
  using Pool = bycorf::detail::CoroutineFramePool;
  std::vector<void*> frames;
  std::barrier start(3);
  std::thread owner([&] {
    Pool pool;
    // Mix arena-backed frames with overflow allocations.
    for (int i = 0; i < 256; ++i) frames.push_back(pool.Allocate(32768));
    start.arrive_and_wait();
  });
  auto release = [&](unsigned first) {
    Pool pool;
    start.arrive_and_wait();
    for (auto i = first; i < frames.size(); i += 2) {
      std::memset(frames[i], 1, 32768);
      pool.Release(frames[i], 32768);
    }
  };
  std::thread remote(release, 1);
  release(2);
  remote.join();
  owner.join();
  std::memset(frames.front(), 2, 32768);
  Pool pool;
  pool.Release(frames.front(), 32768);
  constexpr auto large = 4 * 1024 * 1024 + 1;
  pool.Release(pool.Allocate(large), large);
}

TEST(CoroutineFramePool, OwnerExitAfterPartialDrain) {
  using Pool = bycorf::detail::CoroutineFramePool;
  Pool receiver;
  void* late;
  {
    Pool owner;
    late = owner.Allocate(128);
    void* batch[80];
    for (auto& item : batch) item = owner.Allocate(512);
    for (auto* item : batch) receiver.Release(item, 512);
    auto* frame = owner.Allocate(512);
    owner.Release(frame, 512);
  }
  receiver.Release(late, 128);
}

TEST_F(TaskTransfer, SequentialAwaitsBoundNativeStack) {
  EXPECT_TRUE(RunTask(Sequential(100000), 4999950000ULL));
}

TEST_F(TaskTransfer, NestedAwaitsBoundNativeStack) {
  EXPECT_TRUE(RunTask(Nested(100000), 100001));
}

TEST_F(TaskTransfer, SuspensionsMoveOnlyResultsAndBackgroundHooks) {
  bycorf::MutableCurrentTaskClass() = bycorf::TaskClass::kBackground;
  EXPECT_TRUE(RunTask(Mixed(), 20ULL * 49995000 + 190));
  EXPECT_GT(background_registrations, 0u);
}

TEST_F(TaskTransfer, RootDestructionOwnsSuspendedChild) {
  auto task = CancelledParent();
  auto handle = std::move(task).ReleaseHandle();
  handle.resume();
  EXPECT_FALSE(handle.done());
  EXPECT_TRUE(pending);
  EXPECT_EQ(live, 2u);
  // The event owner cancels its outstanding wake before reclaiming the root.
  pending = {};
  handle.destroy();
  EXPECT_EQ(live, 0u);
}

TEST_F(TaskTransfer, DetachedCompletionDestroysRootOnce) {
  unsigned completions = 0;
  auto task = Sequential(100000);
  task.SetCompletionCallback(&completions,
                             [](void* context, auto handle) noexcept {
                               ++*static_cast<unsigned*>(context);
                               handle.destroy();
                             });
  std::move(task).ReleaseHandle().resume();
  EXPECT_EQ(completions, 1u);
  EXPECT_EQ(live, 0u);
  EXPECT_GT(forgotten, 0u);
}

TEST_F(TaskTransfer, ReentrantCompletionsRunEveryChild) {
  unsigned completions = 0;
  auto reentrant = Sequential(1000);
  reentrant.SetCompletionCallback(
      &completions, [](void* context, auto handle) noexcept {
        ++*static_cast<unsigned*>(context);
        handle.destroy();
        for (unsigned i = 0; i < 2; ++i) {
          auto child = Sequential(1000);
          child.SetCompletionCallback(context,
                                      [](void* result, auto done) noexcept {
                                        ++*static_cast<unsigned*>(result);
                                        done.destroy();
                                      });
          std::move(child).ReleaseHandle().resume();
        }
      });
  std::move(reentrant).ReleaseHandle().resume();
  EXPECT_EQ(completions, 3u);
  EXPECT_EQ(live, 0u);
}
}  // namespace

namespace bycorf {
// Isolate Task transfer/ownership from I/O. The real frame allocator is used;
// scheduler hooks are counted while the test drives explicit owner-local wakes.
void RegisterBackgroundTask(std::coroutine_handle<>) noexcept {
  ++background_registrations;
}
void ForgetTaskScheduling(std::coroutine_handle<>) noexcept { ++forgotten; }
}  // namespace bycorf

int main(int argc, char** argv) {
  constexpr char kChild[] = "--bycorf-bounded-stack";
  const bool child = argc > 1 && std::strcmp(argv[argc - 1], kChild) == 0;
  if (child) argv[--argc] = nullptr;
  // Preserve filters, shuffle/repeat, and XML output across exec; GoogleTest
  // removes its own flags from argv during initialization.
  std::vector<char*> arguments(argv, argv + argc);
  testing::InitGoogleTest(&argc, argv);
  if (child || GTEST_FLAG_GET(list_tests)) return RUN_ALL_TESTS();

  // The limit must precede exec so the native stack mapping starts bounded.
  // Discovery only lists cases and must never run this stress setup.
  const rlimit stack{512 * 1024, 512 * 1024};
  const rlimit core{0, 0};
  if (setrlimit(RLIMIT_STACK, &stack) || setrlimit(RLIMIT_CORE, &core)) {
    std::cerr << "cannot set bounded-stack test limits\n";
    return 1;
  }
  arguments.push_back(const_cast<char*>(kChild));
  arguments.push_back(nullptr);
  execv("/proc/self/exe", arguments.data());
  std::cerr << "cannot exec bounded-stack tests\n";
  return 1;
}
