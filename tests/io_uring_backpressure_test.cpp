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

#include <fcntl.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <iostream>
#include <string>
#include <string_view>

#include "bycorf/io/io_uring_backend.h"
#include "bycorf/runtime/worker.h"

namespace {

struct Completion final : bycorf::IoCompletion {
  unsigned calls = 0;
  int result = 0;

  void Complete(bycorf::Worker&, int value, unsigned flags) override {
    ASSERT_TRUE(++calls == 1);
    ASSERT_TRUE(flags == bycorf::kCompletionNone);
    result = value;
  }
};

struct Fixture {
  void Init() {
    const auto status = backend.Init(
        {.ring_entries_ = 2, .recv_buffer_count_ = 0}, &worker, -1);
    if (!status.ok()) std::cerr << status << '\n';
    ASSERT_TRUE(status.ok());
  }

  bycorf::Worker worker;
  bycorf::IoUringBackend backend;
};

template <typename Backend, typename Predicate>
void Drain(Backend& backend, Predicate done) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!done()) {
    ASSERT_TRUE(std::chrono::steady_clock::now() < deadline);
    const auto status = backend.Submit();
    ASSERT_TRUE(status.ok() || absl::IsUnavailable(status));
    backend.Poll();
  }
}

TEST(IoUringBackpressure, SetupErrorNamesTheKernelAndTheRingSize) {
  // More entries than any kernel accepts fail with EINVAL, as do setup flags
  // that an old kernel does not know. The message has to help in both cases.
  bycorf::Worker worker;
  bycorf::IoUringBackend backend;
  const auto status = backend.Init(
      {.ring_entries_ = 1u << 20, .recv_buffer_count_ = 0}, &worker, -1);
  EXPECT_TRUE(absl::IsFailedPrecondition(status)) << status;
  EXPECT_NE(status.message().find("Linux 6.1"), std::string::npos) << status;
  EXPECT_NE(status.message().find("ring_entries_, which is 1048576"),
            std::string::npos)
      << status;
}

TEST(IoUringBackpressure, AbsoluteDeadlinesSurviveDeferredSubmission) {
  // These objects outlive the backend, including on an assertion failure.
  std::array<Completion, 16> tags;
  timespec now{};
  ASSERT_EQ(clock_gettime(CLOCK_MONOTONIC, &now), 0);
  const __kernel_timespec expired{.tv_sec = now.tv_sec, .tv_nsec = now.tv_nsec};
  Fixture f;
  ASSERT_NO_FATAL_FAILURE(f.Init());
  for (auto& tag : tags)
    ASSERT_TRUE(f.backend.SubmitDeadline(expired, &tag).ok());
  // Sixteen requests exceed this fixture's two-entry SQ. Every request must
  // expire after submission rather than restarting a relative timeout.
  Drain(f.backend, [&] {
    return std::all_of(tags.begin(), tags.end(),
                       [](const auto& tag) { return tag.calls == 1; });
  });
  for (const auto& tag : tags) EXPECT_EQ(tag.result, -ETIME);
}

TEST(IoUringBackpressure, SendsAndWake) {
  Fixture source, peer;
  ASSERT_NO_FATAL_FAILURE(source.Init());
  ASSERT_NO_FATAL_FAILURE(peer.Init());
  int sockets[2];
  ASSERT_TRUE(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0,
                         sockets) == 0);
  constexpr std::size_t kCount = 64;
  std::array<Completion, kCount> tags;
  std::array<std::byte, kCount> payload;
  std::array<iovec, kCount> vectors;
  std::array<msghdr, kCount> messages{};
  // Submit the initial wake poll so both SQ slots are available to the burst.
  ASSERT_TRUE(source.backend.Submit().ok());
  for (std::size_t i = 0; i < kCount; ++i) {
    payload[i] = std::byte(i);
    vectors[i] = {.iov_base = &payload[i], .iov_len = 1};
    messages[i].msg_iov = &vectors[i];
    messages[i].msg_iovlen = 1;
    // Exercise both preparation callbacks in the real SQ and the pending FIFO.
    // Indirect sendmsg arguments remain caller-owned through completion.
    ASSERT_TRUE((i % 2 == 0 ? source.backend.SubmitSend(
                                  {.fd_ = sockets[0]},
                                  std::span(payload).subspan(i, 1), &tags[i])
                            : source.backend.SubmitSendMsg(
                                  {.fd_ = sockets[0]}, &messages[i], &tags[i]))
                    .ok());
  }
  source.backend.WakeRemote(peer.backend.WakeHandle());
  for (const auto& tag : tags) ASSERT_TRUE(tag.calls == 0);

  // A completion-only check misses hidden io_uring_enter calls that free SQ
  // slots without reaping. The peer must see no data before the event loop
  // explicitly submits this burst, even though it exceeds the ring capacity.
  std::array<std::byte, kCount> received;
  ASSERT_TRUE(
      recv(sockets[1], received.data(), received.size(), MSG_DONTWAIT) == -1);
  ASSERT_TRUE(errno == EAGAIN || errno == EWOULDBLOCK);
  ASSERT_TRUE(peer.backend.Submit().ok());
  ASSERT_TRUE(!peer.backend.Poll());

  bool peer_woken = false;
  Drain(source.backend, [&] {
    // DEFER_TASKRUN can defer MSG_RING delivery until the target ring enters
    // the kernel, even when both rings share a thread. Drive the peer as its
    // worker would: Submit runs deferred task work; Poll consumes ready CQEs.
    const auto status = peer.backend.Submit();
    EXPECT_TRUE(status.ok() || absl::IsUnavailable(status)) << status;
    peer_woken |= peer.backend.Poll();
    for (const auto& tag : tags)
      if (tag.calls == 0) return false;
    return peer_woken;
  });
  for (const auto& tag : tags) ASSERT_TRUE(tag.result == 1);
  ASSERT_TRUE(recv(sockets[1], received.data(), received.size(),
                   MSG_DONTWAIT) == static_cast<ssize_t>(received.size()));
  ASSERT_TRUE(received == payload);
  ASSERT_TRUE(close(sockets[0]) == 0);
  ASSERT_TRUE(close(sockets[1]) == 0);
  std::cout << "PASS deferred sends, FIFO payloads and queued peer wake\n";
}

TEST(IoUringBackpressure, QueuedCancellation) {
  Fixture fixture;
  ASSERT_NO_FATAL_FAILURE(fixture.Init());
  const int event = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
  ASSERT_TRUE(event >= 0);
  std::array<Completion, 16> tags;
  for (std::size_t i = 0; i + 1 < tags.size(); ++i)
    ASSERT_TRUE(fixture.backend.SubmitPoll(event, POLLIN, &tags[i]).ok());
  const __kernel_timespec timeout{.tv_sec = 60, .tv_nsec = 0};
  ASSERT_TRUE(fixture.backend.SubmitTimeout(timeout, &tags.back()).ok());
  // Both the target and its cancel are behind a full SQ. Cancellation must
  // still deliver the target's terminal completion before its tag is released.
  ASSERT_TRUE(fixture.backend.SubmitCancel(&tags.back()).ok());
  for (const auto& tag : tags) ASSERT_TRUE(tag.calls == 0);
  Drain(fixture.backend, [&] { return tags.back().calls != 0; });
  ASSERT_TRUE(tags.back().result == -ECANCELED);
  for (std::size_t i = 0; i + 1 < tags.size(); ++i)
    ASSERT_TRUE(tags[i].calls == 0);

  const std::uint64_t one = 1;
  ASSERT_TRUE(write(event, &one, sizeof(one)) == sizeof(one));
  Drain(fixture.backend, [&] {
    for (const auto& tag : tags)
      if (tag.calls == 0) return false;
    return true;
  });
  for (std::size_t i = 0; i + 1 < tags.size(); ++i)
    ASSERT_TRUE((tags[i].result & POLLIN) != 0);
  ASSERT_TRUE(fixture.backend.Submit().ok());
  fixture.backend.Poll();
  ASSERT_TRUE(tags.back().calls == 1);
  ASSERT_TRUE(close(event) == 0);
  std::cout << "PASS queued cancellation and exactly-once completions\n";
}

TEST(IoUringBackpressure, ClosedDescriptorReuse) {
  Fixture fixture;
  ASSERT_NO_FATAL_FAILURE(fixture.Init());
  int original[2], replacement[2];
  ASSERT_TRUE(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0,
                         original) == 0);
  ASSERT_TRUE(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0,
                         replacement) == 0);
  const std::array<std::byte, 1> payload{std::byte{0x5a}};
  std::array<Completion, 16> tags;
  // Initialization occupies one SQ slot; the first send is in the real SQ,
  // while later sends are software-queued. Neither may outlive this fd's
  // identity, and cancellation callbacks must remain deferred.
  for (auto& tag : tags)
    ASSERT_TRUE(
        fixture.backend.SubmitSend({.fd_ = original[0]}, payload, &tag).ok());
  fixture.backend.CancelUnsubmittedForFd(original[0]);
  for (const auto& tag : tags) ASSERT_TRUE(tag.calls == 0);
  ASSERT_TRUE(close(original[0]) == 0);
  ASSERT_TRUE(dup2(replacement[0], original[0]) == original[0]);
  ASSERT_TRUE(close(replacement[0]) == 0);

  Drain(fixture.backend, [&] {
    for (const auto& tag : tags)
      if (tag.calls == 0) return false;
    return true;
  });
  for (const auto& tag : tags) ASSERT_TRUE(tag.result == -ECANCELED);
  std::byte received{};
  ASSERT_TRUE(recv(original[1], &received, 1, MSG_DONTWAIT) == 0);
  ASSERT_TRUE(recv(replacement[1], &received, 1, MSG_DONTWAIT) == -1);
  ASSERT_TRUE(errno == EAGAIN || errno == EWOULDBLOCK);

  Completion fresh;
  ASSERT_TRUE(
      fixture.backend.SubmitSend({.fd_ = original[0]}, payload, &fresh).ok());
  Drain(fixture.backend, [&] { return fresh.calls != 0; });
  ASSERT_TRUE(fresh.result == 1);
  ASSERT_TRUE(recv(replacement[1], &received, 1, MSG_DONTWAIT) == 1);
  ASSERT_TRUE(received == payload.front());
  ASSERT_TRUE(close(original[0]) == 0);
  ASSERT_TRUE(close(original[1]) == 0);
  ASSERT_TRUE(close(replacement[1]) == 0);
  std::cout << "PASS cancellation before close protects reused descriptors\n";
}

TEST(IoUringBackpressure, QueuedReceiveCancellation) {
  Fixture fixture;
  ASSERT_NO_FATAL_FAILURE(fixture.Init());
  const int event = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
  ASSERT_TRUE(event >= 0);
  std::array<Completion, 8> blockers;
  for (auto& tag : blockers)
    ASSERT_TRUE(fixture.backend.SubmitPoll(event, POLLIN, &tag).ok());

  int sockets[2];
  ASSERT_TRUE(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0,
                         sockets) == 0);
  bycorf::Connection connection;
  connection.worker_ = &fixture.worker;
  connection.file_.fd_ = sockets[0];
  connection.closed_ = false;
  ASSERT_TRUE(send(sockets[1], "x", 1, MSG_NOSIGNAL) == 1);
  ASSERT_TRUE(fixture.backend.StartRecvMultishot(&connection).ok());
  ASSERT_TRUE(connection.recv_armed_ && connection.inflight_ops_ == 1);
  connection.recv_paused_ = true;
  Completion cancelled;
  ASSERT_TRUE(fixture.backend.SubmitCancelRecv(&connection, &cancelled).ok());
  ASSERT_TRUE(cancelled.calls == 0);
  ASSERT_TRUE(connection.recv_armed_ && connection.inflight_ops_ == 1);
  Drain(fixture.backend, [&] { return cancelled.calls != 0; });
  ASSERT_TRUE(cancelled.result == 0);
  ASSERT_TRUE(!connection.recv_armed_ && connection.inflight_ops_ == 0);
  ASSERT_TRUE(connection.received_buffers_.empty());
  char received = 0;
  ASSERT_TRUE(recv(sockets[0], &received, 1, MSG_DONTWAIT) == 1);
  ASSERT_TRUE(received == 'x');

  const std::uint64_t one = 1;
  ASSERT_TRUE(write(event, &one, sizeof(one)) == sizeof(one));
  Drain(fixture.backend, [&] {
    for (const auto& tag : blockers)
      if (tag.calls == 0) return false;
    return true;
  });
  ASSERT_TRUE(close(event) == 0);
  ASSERT_TRUE(close(sockets[0]) == 0);
  ASSERT_TRUE(close(sockets[1]) == 0);
  std::cout << "PASS queued receive cancellation drains connection ownership\n";
}

// Two connections share a ring of four buffers. The first never consumes, so it
// ends up holding all of them; the second must still receive, and the ring must
// take over again once its buffers are back. Kernels that refuse the ring run
// the same steps on the one-shot fallback.
TEST(IoUringBackpressure, ExhaustedReceiveRingLeavesOtherConnectionsReadable) {
  constexpr unsigned kEntries = 4;
  bycorf::Worker worker;
  bycorf::IoUringBackend backend;
  ASSERT_TRUE(backend
                  .Init({.ring_entries_ = 64, .recv_buffer_count_ = kEntries},
                        &worker, -1)
                  .ok());
  std::array<std::array<int, 2>, 2> sockets;
  std::array<bycorf::Connection, 2> connections;
  for (std::size_t i = 0; i < connections.size(); ++i) {
    ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0,
                         sockets[i].data()),
              0);
    connections[i].worker_ = &worker;
    connections[i].file_.fd_ = sockets[i][0];
    connections[i].closed_ = false;
    ASSERT_TRUE(backend.StartRecvMultishot(&connections[i]).ok());
  }
  auto& stalled = connections[0];
  auto& healthy = connections[1];
  auto poll_for = [&](std::chrono::milliseconds duration) {
    const auto deadline = std::chrono::steady_clock::now() + duration;
    while (std::chrono::steady_clock::now() < deadline) {
      (void)backend.Submit();
      backend.Poll();
    }
  };
  for (unsigned i = 0; i < 2 * kEntries; ++i) {
    ASSERT_EQ(send(sockets[0][1], "x", 1, MSG_NOSIGNAL), 1);
    poll_for(std::chrono::milliseconds(5));
  }
  const auto held = stalled.received_buffers_.size();
  ASSERT_GE(held, 1U);
  ASSERT_LE(held, kEntries);

  auto exchange = [&](char byte) {
    ASSERT_EQ(send(sockets[1][1], &byte, 1, MSG_NOSIGNAL), 1);
    ASSERT_NO_FATAL_FAILURE(
        Drain(backend, [&] { return !healthy.received_buffers_.empty(); }));
    const auto received = healthy.received_buffers_.front();
    const auto view = backend.ViewRecvBuffer(&healthy, received.buffer_id_, 0,
                                             received.size_);
    ASSERT_EQ(view.size(), 1U);
    EXPECT_EQ(view.front(), static_cast<std::byte>(byte));
    healthy.received_buffers_.pop_front();
    backend.ReleaseRecvBuffer(&healthy, received.buffer_id_);
    ASSERT_TRUE(backend.StartRecvMultishot(&healthy).ok());
  };
  for (const char byte : {'a', 'b', 'c'})
    ASSERT_NO_FATAL_FAILURE(exchange(byte));

  // The stalled reader catches up without losing what the socket kept back.
  std::size_t consumed = 0;
  while (consumed < 2 * kEntries) {
    ASSERT_NO_FATAL_FAILURE(
        Drain(backend, [&] { return !stalled.received_buffers_.empty(); }));
    const auto received = stalled.received_buffers_.front();
    consumed += received.size_;
    stalled.received_buffers_.pop_front();
    backend.ReleaseRecvBuffer(&stalled, received.buffer_id_);
    if (stalled.received_buffers_.empty())
      ASSERT_TRUE(backend.StartRecvMultishot(&stalled).ok());
  }
  EXPECT_EQ(consumed, 2 * kEntries);
  ASSERT_NO_FATAL_FAILURE(exchange('d'));
  ASSERT_NO_FATAL_FAILURE(exchange('e'));
  if (held == kEntries) {
    EXPECT_TRUE(healthy.recv_from_ring_);
    EXPECT_FALSE(healthy.recv_ring_exhausted_);
  }

  backend.Shutdown();
  for (const auto& pair : sockets) {
    close(pair[0]);
    close(pair[1]);
  }
}

TEST(IoUringBackpressure, LateCancelBeforeTagReuse) {
  Fixture fixture;
  ASSERT_NO_FATAL_FAILURE(fixture.Init());
  const int event = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
  ASSERT_TRUE(event >= 0);
  int sockets[2];
  ASSERT_TRUE(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0,
                         sockets) == 0);
  bycorf::Connection connection;
  connection.worker_ = &fixture.worker;
  connection.file_.fd_ = sockets[0];
  connection.closed_ = false;
  ASSERT_TRUE(fixture.backend.StartRecvMultishot(&connection).ok());
  ASSERT_TRUE(fixture.backend.Submit().ok());
  ASSERT_TRUE(!fixture.backend.HasPending());

  std::array<Completion, 8> blockers;
  for (auto& tag : blockers)
    ASSERT_TRUE(fixture.backend.SubmitPoll(event, POLLIN, &tag).ok());
  Completion cancelled;
  ASSERT_TRUE(fixture.backend.SubmitCancelRecv(&connection, &cancelled).ok());
  ASSERT_TRUE(cancelled.calls == 0);
  ASSERT_TRUE(send(sockets[1], "x", 1, MSG_NOSIGNAL) == 1);
  // Run deferred kernel completion work without publishing or submitting the
  // full SQ/backlog. The receive therefore finishes naturally while its cancel
  // is still wholly owned by the backend's submission queue.
  alarm(2);
  ASSERT_TRUE(io_uring_enter(fixture.backend.WakeHandle(), 0, 1,
                             IORING_ENTER_GETEVENTS, nullptr) >= 0);
  alarm(0);
  ASSERT_TRUE(fixture.backend.Poll());
  ASSERT_TRUE(!connection.recv_armed_ && connection.inflight_ops_ == 0);
  ASSERT_TRUE(connection.received_buffers_.size() == 1);
  ASSERT_TRUE(connection.read_buffer_.front() == std::byte{'x'});
  // This must be delivered by the same Poll, before any queued cancel can
  // enter the kernel. Merely checking the next read would allow FIFO submission
  // to hide a stale cancel that happens to run before the reused tag is armed.
  ASSERT_TRUE(cancelled.calls == 1 && cancelled.result == -ENOENT);

  connection.received_buffers_.clear();
  ASSERT_TRUE(fixture.backend.StartRecvMultishot(&connection).ok());
  ASSERT_TRUE(connection.recv_armed_ && connection.inflight_ops_ == 1);
  ASSERT_TRUE(send(sockets[1], "y", 1, MSG_NOSIGNAL) == 1);
  const std::uint64_t one = 1;
  ASSERT_TRUE(write(event, &one, sizeof(one)) == sizeof(one));
  Drain(fixture.backend, [&] {
    for (const auto& tag : blockers)
      if (tag.calls == 0) return false;
    return !connection.received_buffers_.empty();
  });
  ASSERT_TRUE(cancelled.calls == 1);
  ASSERT_TRUE(!connection.recv_armed_ && connection.inflight_ops_ == 0);
  ASSERT_TRUE(connection.read_buffer_.front() == std::byte{'y'});
  ASSERT_TRUE(close(event) == 0);
  ASSERT_TRUE(close(sockets[0]) == 0);
  ASSERT_TRUE(close(sockets[1]) == 0);
  std::cout
      << "PASS natural completion retires queued cancel before tag reuse\n";
}

TEST(IoUringBackpressure, PendingWaitAndShutdown) {
  Fixture fixture;
  ASSERT_NO_FATAL_FAILURE(fixture.Init());
  const int event = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
  ASSERT_TRUE(event >= 0);
  {
    std::array<Completion, 8> tags;
    for (auto& tag : tags)
      ASSERT_TRUE(fixture.backend.SubmitPoll(event, POLLIN, &tag).ok());
    ASSERT_TRUE(fixture.backend.SubmitCancel(&tags.back()).ok());
    ASSERT_TRUE(fixture.backend.HasPending());
    // None of these polls can complete. Blocking here would strand both the
    // unsubmitted work and the software cancellation completion behind it.
    alarm(2);
    ASSERT_TRUE(fixture.backend.Wait(-1));
    alarm(0);
    for (const auto& tag : tags) ASSERT_TRUE(tag.calls == 0);
    fixture.backend.Shutdown();
    ASSERT_TRUE(!fixture.backend.HasPending());
    ASSERT_TRUE(!fixture.backend.Poll());
  }
  ASSERT_TRUE(close(event) == 0);

  // Old tags are now destroyed. Reusing the backend must not issue abandoned
  // SQEs or dispatch their synthetic completions into the old caller's state.
  ASSERT_TRUE(fixture.backend
                  .Init({.ring_entries_ = 2, .recv_buffer_count_ = 0},
                        &fixture.worker, -1)
                  .ok());
  Completion fresh;
  const __kernel_timespec timeout{.tv_sec = 0, .tv_nsec = 1};
  ASSERT_TRUE(fixture.backend.SubmitTimeout(timeout, &fresh).ok());
  Drain(fixture.backend, [&] { return fresh.calls != 0; });
  ASSERT_TRUE(fresh.result == -ETIME);
  std::cout << "PASS pending work prevents park and shutdown drops old state\n";
}

TEST(IoUringBackpressure, StorageReads) {
  Fixture fixture;
  ASSERT_NO_FATAL_FAILURE(fixture.Init());
  char path[] = "/tmp/bycorf-uring-backpressure-XXXXXX";
  const int file = mkstemp(path);
  ASSERT_TRUE(file >= 0);
  std::array<std::byte, 64> payload;
  for (std::size_t i = 0; i < payload.size(); ++i) payload[i] = std::byte(i);
  ASSERT_TRUE(write(file, payload.data(), payload.size()) ==
              static_cast<ssize_t>(payload.size()));
  ASSERT_TRUE(fixture.backend.RegisterFixedFiles(1).ok());
  Completion opened;
  ASSERT_TRUE(
      fixture.backend.SubmitOpenDirect(path, O_RDONLY, 0, {0}, &opened).ok());
  Drain(fixture.backend, [&] { return opened.calls != 0; });
  ASSERT_TRUE(opened.result == 0);
  ASSERT_TRUE(unlink(path) == 0);
  ASSERT_TRUE(close(file) == 0);

  std::array<Completion, 16> tags;
  std::array<std::byte, 64> received{};
  const iovec region{.iov_base = received.data(), .iov_len = received.size()};
  ASSERT_TRUE(fixture.backend.RegisterBuffers(std::span(&region, 1)).ok());
  for (std::size_t i = 0; i < tags.size(); ++i) {
    const auto buffer = std::span(received).subspan(i * 4, 4);
    ASSERT_TRUE(
        (i % 2 == 0 ? fixture.backend.SubmitRead({0}, buffer, i * 4, &tags[i])
                    : fixture.backend.SubmitReadFixed(
                          {0}, {.data_ = buffer.data(), .size_ = buffer.size()},
                          i * 4, &tags[i]))
            .ok());
  }
  for (const auto& tag : tags) ASSERT_TRUE(tag.calls == 0);
  Drain(fixture.backend, [&] {
    for (const auto& tag : tags)
      if (tag.calls == 0) return false;
    return true;
  });
  for (const auto& tag : tags) ASSERT_TRUE(tag.result == 4);
  ASSERT_TRUE(received == payload);
  Completion closed;
  ASSERT_TRUE(fixture.backend.SubmitCloseDirect({0}, &closed).ok());
  Drain(fixture.backend, [&] { return closed.calls != 0; });
  ASSERT_TRUE(closed.result == 0);
  std::cout << "PASS queued fixed-file reads preserve buffers and offsets\n";
}

TEST(IoUringBackpressure, FixedBufferDescriptorLifetime) {
  Fixture fixture;
  ASSERT_NO_FATAL_FAILURE(fixture.Init());
  char path[] = "/tmp/bycorf-fixed-buffer-XXXXXX";
  const int fd = mkstemp(path);
  ASSERT_GE(fd, 0);
  ASSERT_TRUE(fixture.backend.RegisterFixedFiles(1).ok());
  Completion opened;
  ASSERT_TRUE(
      fixture.backend.SubmitOpenDirect(path, O_RDWR, 0, {0}, &opened).ok());
  Drain(fixture.backend, [&] { return opened.calls != 0; });
  ASSERT_EQ(opened.result, 0);
  ASSERT_EQ(unlink(path), 0);
  ASSERT_EQ(close(fd), 0);

  std::array<std::byte, 64> payload, received{};
  for (std::size_t i = 0; i < payload.size(); ++i) payload[i] = std::byte(i);
  const std::array<iovec, 2> regions{
      {{payload.data(), payload.size()}, {received.data(), received.size()}}};
  ASSERT_TRUE(fixture.backend.RegisterBuffers(regions).ok());
  std::array<Completion, 16> writes, reads;
  bycorf::FixedBuffer descriptor;
  for (std::size_t i = 0; i < writes.size(); ++i) {
    descriptor = {.data_ = payload.data() + i * 4, .size_ = 4, .index_ = 0};
    ASSERT_TRUE(
        fixture.backend.SubmitWriteFixed({0}, descriptor, i * 4, &writes[i])
            .ok());
  }
  // Most requests are queued behind the two-entry SQ. Reusing and clearing
  // the descriptor must not change their saved buffer, length or index.
  descriptor = {};
  for (const auto& tag : writes) ASSERT_EQ(tag.calls, 0u);
  Drain(fixture.backend, [&] {
    for (const auto& tag : writes)
      if (tag.calls == 0) return false;
    return true;
  });
  for (const auto& tag : writes) ASSERT_EQ(tag.result, 4);
  for (std::size_t i = 0; i < reads.size(); ++i) {
    descriptor = {.data_ = received.data() + i * 4, .size_ = 4, .index_ = 1};
    ASSERT_TRUE(
        fixture.backend.SubmitReadFixed({0}, descriptor, i * 4, &reads[i])
            .ok());
  }
  descriptor = {};
  for (const auto& tag : reads) ASSERT_EQ(tag.calls, 0u);
  Drain(fixture.backend, [&] {
    for (const auto& tag : reads)
      if (tag.calls == 0) return false;
    return true;
  });
  for (const auto& tag : reads) ASSERT_EQ(tag.result, 4);
  ASSERT_EQ(received, payload);
  Completion closed;
  ASSERT_TRUE(fixture.backend.SubmitCloseDirect({0}, &closed).ok());
  Drain(fixture.backend, [&] { return closed.calls != 0; });
  ASSERT_EQ(closed.result, 0);
}

// Both facades enqueue operations on the same ring. Only the owner advances
// kernel submissions/completions; stopping either facade leaves the ring
// available until the worker shuts it down.
TEST(IoUringBackpressure, NetworkAndStorageShareRing) {
  struct BackendOwner : bycorf::IoUringBackend,
                        bycorf::NetBackend<BackendOwner>,
                        bycorf::StorageBackend<BackendOwner> {
    bycorf::IoUringBackend& KernelBackend() noexcept { return *this; }
    const bycorf::IoUringBackend& KernelBackend() const noexcept {
      return *this;
    }
  };
  bycorf::Worker worker;
  BackendOwner owner;
  auto& kernel = owner.KernelBackend();
  auto& network = static_cast<bycorf::NetBackend<BackendOwner>&>(owner);
  auto& storage = static_cast<bycorf::StorageBackend<BackendOwner>&>(owner);
  ASSERT_TRUE(
      kernel.Init({.ring_entries_ = 2, .recv_buffer_count_ = 0}, &worker, -1)
          .ok());
  ASSERT_TRUE(network.Init({}, &worker).ok());
  ASSERT_TRUE(storage.Init(&worker).ok());
  ASSERT_FALSE(storage.NeedsPolling());
  ASSERT_TRUE(storage.RegisterFixedFiles(1).ok());

  Completion opened;
  ASSERT_TRUE(
      storage.SubmitOpenDirect("/dev/zero", O_RDONLY, 0, {0}, &opened).ok());
  Drain(kernel, [&] { return opened.calls != 0; });
  ASSERT_EQ(opened.result, 0);

  int sockets[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0,
                       sockets),
            0);
  std::array<std::byte, 16> bytes;
  bytes.fill(std::byte{1});
  const std::array<std::byte, 1> payload{std::byte{42}};
  Completion read, sent;
  ASSERT_TRUE(storage.SubmitRead({0}, bytes, 0, &read).ok());
  ASSERT_TRUE(network.SubmitSend({.fd_ = sockets[0]}, payload, &sent).ok());
  ASSERT_EQ(read.calls, 0u);
  ASSERT_EQ(sent.calls, 0u);
  // Kernel storage never requests a separate poll or keeps the worker spinning.
  ASSERT_FALSE(storage.NeedsPolling());
  Drain(kernel, [&] { return read.calls != 0 && sent.calls != 0; });
  ASSERT_EQ(read.result, bytes.size());
  ASSERT_EQ(sent.result, 1);
  EXPECT_EQ(bytes, (std::array<std::byte, 16>{}));
  std::byte received;
  ASSERT_EQ(recv(sockets[1], &received, 1, 0), 1);
  EXPECT_EQ(received, payload[0]);
  ASSERT_EQ(close(sockets[0]), 0);
  ASSERT_EQ(close(sockets[1]), 0);

  storage.Shutdown();
  network.Shutdown();
  Completion closed;
  ASSERT_TRUE(kernel.SubmitCloseDirect({0}, &closed).ok());
  Drain(kernel, [&] { return closed.calls != 0; });
  ASSERT_EQ(closed.result, 0);
}

TEST(IoUringBackpressure, ClosedConnectionDiscardsInFlightReceive) {
  bycorf::Worker worker;
  bycorf::IoUringBackend backend;
  ASSERT_TRUE(
      backend.Init({.ring_entries_ = 64, .recv_buffer_count_ = 4}, &worker, -1)
          .ok());

  for (unsigned round = 0; round < 8; ++round) {
    int sockets[2];
    ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0,
                         sockets),
              0);
    bycorf::Connection connection;
    connection.worker_ = &worker;
    connection.file_.fd_ = sockets[0];
    connection.closed_ = false;
    ASSERT_TRUE(backend.StartRecvMultishot(&connection).ok());
    ASSERT_TRUE(backend.Submit().ok());

    ASSERT_EQ(send(sockets[1], "ab", 2, MSG_NOSIGNAL), 2);
    // Let the kernel post the positive receive CQE before the connection
    // closes and before Poll() reaps it.
    alarm(2);
    ASSERT_GE(io_uring_enter(backend.WakeHandle(), 0, 1, IORING_ENTER_GETEVENTS,
                             nullptr),
              0);
    alarm(0);

    connection.last_error_ = absl::CancelledError("local close");
    connection.closing_ = true;
    connection.state_ = bycorf::ConnectionState::kClosing;
    ASSERT_TRUE(backend.SubmitCancelRecv(&connection, nullptr).ok());
    ASSERT_EQ(close(sockets[0]), 0);
    connection.file_.fd_ = -1;
    connection.closed_ = true;
    connection.retired_ = true;

    ASSERT_NO_FATAL_FAILURE(Drain(backend, [&] {
      return !connection.recv_armed_ && connection.inflight_ops_ == 0;
    }));
    EXPECT_TRUE(connection.received_buffers_.empty()) << "round " << round;
    EXPECT_TRUE(absl::IsCancelled(connection.last_error_))
        << connection.last_error_;
    EXPECT_FALSE(connection.needs_recv_rearm_);
    ASSERT_EQ(close(sockets[1]), 0);
  }

  // A subsequent connection must still receive cleanly without ring starvation.
  int sockets[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0,
                       sockets),
            0);
  bycorf::Connection healthy;
  healthy.worker_ = &worker;
  healthy.file_.fd_ = sockets[0];
  healthy.closed_ = false;
  ASSERT_TRUE(backend.StartRecvMultishot(&healthy).ok());
  ASSERT_EQ(send(sockets[1], "z", 1, MSG_NOSIGNAL), 1);
  ASSERT_NO_FATAL_FAILURE(
      Drain(backend, [&] { return !healthy.received_buffers_.empty(); }));
  const auto received = healthy.received_buffers_.front();
  const auto view =
      backend.ViewRecvBuffer(&healthy, received.buffer_id_, 0, received.size_);
  ASSERT_EQ(view.size(), 1U);
  EXPECT_EQ(view.front(), std::byte{'z'});
  EXPECT_FALSE(healthy.recv_ring_exhausted_);
  healthy.received_buffers_.pop_front();
  backend.ReleaseRecvBuffer(&healthy, received.buffer_id_);
  if (healthy.recv_armed_) {
    healthy.closing_ = true;
    healthy.state_ = bycorf::ConnectionState::kClosing;
    ASSERT_TRUE(backend.SubmitCancelRecv(&healthy, nullptr).ok());
    ASSERT_NO_FATAL_FAILURE(Drain(backend, [&] {
      return !healthy.recv_armed_ && healthy.inflight_ops_ == 0;
    }));
  }
  ASSERT_EQ(close(sockets[0]), 0);
  ASSERT_EQ(close(sockets[1]), 0);
  backend.Shutdown();
}

}  // namespace

namespace bycorf {

class IoUringBackendTestPeer {
 public:
  static void TestClosedConnectionRecyclesMultishotRingBuffer() {
    Worker worker;
    IoUringBackend backend;
    ASSERT_TRUE(
        backend.Init({.ring_entries_ = 8, .recv_buffer_count_ = 0}, &worker, -1)
            .ok());

    constexpr unsigned kEntries = 4;
    constexpr unsigned kBufSize = 64;
    alignas(4096) std::array<std::byte, 4096> ring_mem{};
    auto* ring = reinterpret_cast<io_uring_buf_ring*>(ring_mem.data());
    io_uring_buf_ring_init(ring);

    backend.recv_multishot_enabled_ = true;
    backend.multishot_ring_.ring_ = ring;
    backend.multishot_ring_.entries_ = kEntries;
    backend.multishot_ring_.available_ = kEntries;
    backend.multishot_ring_.buffer_size_ = kBufSize;
    backend.multishot_ring_.mask_ = io_uring_buf_ring_mask(kEntries);
    backend.multishot_ring_.storage_.resize(kEntries * kBufSize);

    Connection connection;
    connection.worker_ = &worker;
    connection.state_ = ConnectionState::kDraining;
    connection.closing_ = true;
    connection.closed_ = true;
    connection.retired_ = true;
    connection.recv_mode_ = RecvMode::kMultishot;
    connection.recv_from_ring_ = true;
    connection.recv_armed_ = true;
    connection.inflight_ops_ = 1;
    connection.last_error_ = absl::CancelledError("closed");

    constexpr std::uint16_t kBid = 2;
    io_uring_cqe data_cqe{};
    data_cqe.res = 16;
    data_cqe.flags =
        IORING_CQE_F_BUFFER | IORING_CQE_F_MORE |
        (static_cast<std::uint32_t>(kBid) << IORING_CQE_BUFFER_SHIFT);
    backend.HandleMultishotRecv(&connection, &data_cqe);

    EXPECT_TRUE(connection.received_buffers_.empty());
    EXPECT_EQ(backend.multishot_ring_.available_, kEntries);
    EXPECT_EQ(ring->tail, 1U);
    EXPECT_EQ(ring->bufs[0].bid, kBid);
    EXPECT_EQ(ring->bufs[0].addr,
              reinterpret_cast<std::uint64_t>(
                  backend.multishot_ring_.storage_.data() + kBid * kBufSize));
    EXPECT_TRUE(connection.recv_armed_);
    EXPECT_EQ(connection.inflight_ops_, 1U);
    EXPECT_TRUE(absl::IsCancelled(connection.last_error_));

    io_uring_cqe cancel_cqe{};
    cancel_cqe.res = -ECANCELED;
    cancel_cqe.flags = 0;
    backend.HandleMultishotRecv(&connection, &cancel_cqe);

    EXPECT_FALSE(connection.recv_armed_);
    EXPECT_EQ(connection.inflight_ops_, 0U);
    EXPECT_FALSE(connection.needs_recv_rearm_);
    EXPECT_TRUE(connection.received_buffers_.empty());
    EXPECT_EQ(backend.multishot_ring_.available_, kEntries);

    // Detach synthetic ring memory before Shutdown frees kernel-owned rings.
    backend.multishot_ring_.ring_ = nullptr;
    backend.Shutdown();
  }
};

}  // namespace bycorf

namespace {

TEST(IoUringBackpressure, ClosedConnectionRecyclesMultishotRingBuffer) {
  bycorf::IoUringBackendTestPeer::
      TestClosedConnectionRecyclesMultishotRingBuffer();
}

}  // namespace
