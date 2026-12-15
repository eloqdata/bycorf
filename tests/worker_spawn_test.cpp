// Copyright (C) 2026 EloqData Inc.
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include <cstddef>
#include <memory>
#include <new>
#include <utility>

#include "bycorf/runtime/worker.h"

namespace {
enum class Failure { kNone, kVector, kRing };
thread_local Failure fail_next = Failure::kNone;
}  // namespace

extern "C" void* __real__Znwm(std::size_t);
extern "C" void* __real__Znam(std::size_t);
extern "C" void* __wrap__Znwm(std::size_t size) {
  if (fail_next == Failure::kVector) {
    fail_next = Failure::kNone;
    throw std::bad_alloc();
  }
  return __real__Znwm(size);
}
extern "C" void* __wrap__Znam(std::size_t size) {
  if (fail_next == Failure::kRing) {
    fail_next = Failure::kNone;
    throw std::bad_alloc();
  }
  return __real__Znam(size);
}

namespace bycorf {
namespace {
Task<absl::Status> Hold(std::shared_ptr<int> resource) {
  ++*resource;
  co_return absl::OkStatus();
}

TEST(WorkerSpawn, RegistrationFailureReleasesUnscheduledFrame) {
  Worker worker;
  auto resource = std::make_shared<int>();
  auto task = Hold(resource);
  fail_next = Failure::kVector;
  EXPECT_THROW(worker.Spawn(std::move(task)), std::bad_alloc);
  fail_next = Failure::kNone;
  EXPECT_EQ(resource.use_count(), 1);
  worker.Spawn(Hold(resource));
  EXPECT_EQ(resource.use_count(), 2);
  worker.DestroyDetachedTasks();
  EXPECT_EQ(resource.use_count(), 1);
}

TEST(WorkerSpawn, QueueGrowthFailureRollsBackRegistration) {
  Worker worker;
  auto resource = std::make_shared<int>();
  // Leave the existing ready tasks intact and fail the first ring growth.
  bool failed = false;
  for (int i = 0; i < 1024 && !failed; ++i) {
    auto task = Hold(resource);
    fail_next = Failure::kRing;
    try {
      worker.Spawn(std::move(task));
    } catch (const std::bad_alloc&) {
      failed = true;
    }
    fail_next = Failure::kNone;
    if (failed) EXPECT_EQ(resource.use_count(), i + 1);
  }
  EXPECT_TRUE(failed);
  worker.DestroyDetachedTasks();
  EXPECT_EQ(resource.use_count(), 1);
  EXPECT_EQ(*resource, 0);
}
}  // namespace
}  // namespace bycorf
