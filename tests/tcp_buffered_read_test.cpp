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

#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstring>
#include <iostream>
#include <limits>
#include <string>
#include <string_view>
#include <utility>

#include "absl/cleanup/cleanup.h"
#include "bycorf/io/storage.h"
#include "bycorf/net/tcp_stream.h"
#include "runtime_test.h"

namespace {

using namespace std::chrono_literals;

absl::Status Check(bool passed, std::string_view message) {
  // Keep the last completed assertion visible if CTest kills a stalled read.
  std::cout << (passed ? "PASS " : "FAIL ") << message << std::endl;
  return passed ? absl::OkStatus() : absl::InternalError(message);
}

absl::Status Send(int fd, std::string_view bytes) {
  while (!bytes.empty()) {
    const auto sent = send(fd, bytes.data(), bytes.size(), MSG_NOSIGNAL);
    if (sent <= 0) return absl::InternalError("send failed");
    bytes.remove_prefix(sent);
  }
  return absl::OkStatus();
}

std::size_t QueuedBytes(const bycorf::Connection& connection) {
  std::size_t bytes = 0;
  for (std::uint32_t i = 0; i < connection.received_buffers_.size(); ++i) {
    const auto buffer = connection.received_buffers_[i];
    bytes += buffer.size_ - buffer.offset_;
  }
  return bytes;
}

bycorf::Task<absl::Status> SendLater(bycorf::Worker& worker, int fd) {
  auto waited = co_await bycorf::SleepFor(worker, 1ms);
  if (!waited.ok()) co_return waited;
  co_return Send(fd, "later");
}

template <bool track_idle_time>
bycorf::Task<absl::Status> CheckReads(bycorf::Worker& worker) {
  int sockets[2];
  if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0,
                 sockets) != 0)
    co_return absl::InternalError("socketpair failed");
  absl::Cleanup close_peer = [&] { close(sockets[1]); };
  bycorf::Connection initial;
  initial.worker_ = &worker;
  initial.file_.fd_ = sockets[0];
  initial.closed_ = false;
  auto* connection = worker.AddConnection(std::move(initial));
  bycorf::TcpStream stream(connection);
  auto storage = stream.BorrowStorage();
  absl::Cleanup close_stream = [&] { (void)stream.Close(); };
  EXPECT_TRUE(stream.IsIdleForReuse());
  const auto sent = Send(sockets[1], "x");
  if (!sent.ok()) co_return sent;
  EXPECT_FALSE(stream.IsIdleForReuse());
  char probe = 0;
  if (::recv(sockets[0], &probe, 1, MSG_DONTWAIT) != 1 || probe != 'x')
    co_return absl::InternalError("idle check consumed input");
  std::string payload(32 * 1024, '\0');
  for (std::size_t i = 0; i < payload.size(); ++i)
    payload[i] = static_cast<char>(i * 31 + i / 257);
  // Use distinct views of the one-shot backing store to make queue boundaries
  // deterministic, including on kernels without provided-buffer support. The
  // reads still use the real backend's checked views and recycling path. Live
  // socket receives below separately cover suspension and terminal events.
  connection->recv_mode_ = bycorf::RecvMode::kOneShot;
  connection->read_buffer_.resize(payload.size());
  std::memcpy(connection->read_buffer_.data(), payload.data(), payload.size());
  // Start the borrowed read inside a descriptor. The callback must see
  // backend storage itself; byte equality alone would miss a staging copy.
  const auto plain = stream.GetPlaintextView();
  if (!plain) co_return absl::InternalError("expected a plaintext view");
  connection->received_buffers_.push_back(
      {.buffer_id_ = 0, .size_ = 4096, .offset_ = 7});
  const auto* expected = connection->read_buffer_.data() + 7;
  bool visited = false;
  auto consume = [&](std::span<const std::byte> bytes) {
    visited = bytes.data() == expected && bytes.size() == 4096 - 7;
  };
  connection->last_error_ = absl::UnavailableError("injected receive error");
  EXPECT_FALSE(stream.IsIdleForReuse());
  auto visit = co_await plain->VisitSome(consume);
  if (!absl::IsUnavailable(visit.status()) || visited ||
      QueuedBytes(*connection) != 4096 - 7)
    co_return absl::InternalError("failed visit consumed receive bytes");
  visit = co_await plain->VisitSome(consume);
  if (!visit.ok() || *visit != 4096 - 7 || !visited ||
      !connection->received_buffers_.empty())
    co_return absl::InternalError("visitor did not consume the front buffer");
  for (std::uint32_t offset = 0; offset < payload.size(); offset += 4096) {
    connection->received_buffers_.push_back(
        {.buffer_id_ = 0, .size_ = offset + 4096, .offset_ = offset});
  }

  std::array<std::byte, 64 * 1024> output;
  auto read = co_await stream.ReadSomeBuffered({});
  auto status = Check(
      read.ok() && *read == 0 && QueuedBytes(*connection) == payload.size(),
      "empty destination preserves queued data");
  if (!status.ok()) co_return status;

  const auto first_size = connection->received_buffers_.front().size_;
  const auto partial = first_size / 2;
  read = co_await stream.ReadSome(std::span(output).first(partial));
  status = Check(read.ok() && *read == partial,
                 "ordinary read leaves a partial front buffer");
  if (!status.ok()) co_return status;
  std::string received(reinterpret_cast<const char*>(output.data()), *read);
  const auto& queue = connection->received_buffers_;
  const auto third_partial = (queue[2].size_ - queue[2].offset_) / 2;
  const auto third_offset = queue[2].offset_ + third_partial;
  const auto limit = queue[0].size_ - queue[0].offset_ + queue[1].size_ -
                     queue[1].offset_ + third_partial;
  read = co_await stream.ReadSomeBuffered(std::span(output).first(limit));
  status =
      Check(read.ok() && *read == limit &&
                connection->received_buffers_.front().offset_ == third_offset,
            "buffered read crosses buffers and stops within the last");
  if (!status.ok()) co_return status;
  received.append(reinterpret_cast<const char*>(output.data()), *read);

  const auto front_remaining = connection->received_buffers_.front().size_ -
                               connection->received_buffers_.front().offset_;
  read = co_await stream.ReadSome(output);
  status = Check(read.ok() && *read == front_remaining &&
                     !connection->received_buffers_.empty(),
                 "ordinary ReadSome still consumes only the front buffer");
  if (!status.ok()) co_return status;
  received.append(reinterpret_cast<const char*>(output.data()), *read);

  const auto queued = QueuedBytes(*connection);
  connection->last_error_ = absl::UnavailableError("injected receive error");
  read = co_await stream.ReadSomeBuffered(output);
  status = Check(absl::IsUnavailable(read.status()) &&
                     QueuedBytes(*connection) == queued &&
                     connection->last_error_.ok(),
                 "pending receive error preserves queued data");
  if (!status.ok()) co_return status;

  // A later invalid view must not discard the successfully consumed prefix.
  // Restore the real buffer identity after observing the deferred error.
  status = Check(connection->received_buffers_.size() >= 2,
                 "multiple remaining buffers for partial-error check");
  if (!status.ok()) co_return status;
  const auto saved_buffer = connection->received_buffers_[1];
  connection->received_buffers_[1].buffer_id_ =
      std::numeric_limits<std::uint16_t>::max();
  const auto valid_prefix = connection->received_buffers_[0].size_ -
                            connection->received_buffers_[0].offset_;
  read = co_await stream.ReadSomeBuffered(output);
  const bool prefix_ok = read.ok() && *read == valid_prefix;
  if (prefix_ok)
    received.append(reinterpret_cast<const char*>(output.data()), *read);
  auto failed = co_await stream.ReadSome(output);
  // The preceding valid descriptor was consumed. Reacquire the invalid front
  // rather than retaining a reference across a potentially shrinking pop.
  if (prefix_ok) connection->received_buffers_.front() = saved_buffer;
  status = Check(prefix_ok && absl::IsInternal(failed.status()),
                 "partial progress is returned before a later buffer error");
  if (!status.ok()) co_return status;

  // Deterministically cover data and EOF already queued together without
  // relying on the kernel to deliver both completions in a particular batch.
  connection->recv_eof_ = true;
  read = co_await stream.ReadSomeBuffered(output);
  status = Check(read.ok() && *read == payload.size() - received.size() &&
                     connection->received_buffers_.empty(),
                 "queued data precedes EOF without filling output");
  if (!status.ok()) co_return status;
  received.append(reinterpret_cast<const char*>(output.data()), *read);
  status =
      Check(received == payload, "all bytes retain order across read modes");
  if (!status.ok()) co_return status;
  read = co_await stream.ReadSomeBuffered(output);
  status = Check(read.ok() && *read == 0,
                 "queued EOF returns zero after buffered data drains");
  if (!status.ok()) co_return status;

  connection->recv_eof_ = false;
  connection->recv_mode_ = bycorf::RecvMode::kMultishot;
  connection->read_buffer_.clear();
  // No bytes are queued now: the first read must suspend, but once the peer
  // sends five bytes it must return without waiting for the rest of output.
  const auto initial_activity = connection->last_active_ms_;
  worker.Spawn(SendLater(worker, sockets[1]));
  read = co_await stream.ReadSomeBuffered(output);
  status =
      Check(read.ok() && *read == 5 &&
                std::string_view(reinterpret_cast<const char*>(output.data()),
                                 *read) == "later",
            "buffered read waits only for initial data");
  if (!status.ok()) co_return status;

  if constexpr (track_idle_time) {
    EXPECT_GT(initial_activity, 0);
    EXPECT_GT(connection->last_active_ms_, initial_activity);
  } else {
    EXPECT_EQ(initial_activity, 0);
    EXPECT_EQ(connection->last_active_ms_, 0);
  }

  status = Send(sockets[1], "before eof");
  if (!status.ok()) co_return status;
  read = co_await stream.ReadSomeBuffered(output);
  status =
      Check(read.ok() && *read == 10 &&
                std::string_view(reinterpret_cast<const char*>(output.data()),
                                 *read) == "before eof",
            "live receive returns the peer payload");
  if (!status.ok()) co_return status;
  // Older kernels can lose the AF_UNIX multishot EOF wake when send and
  // shutdown run back-to-back (Linux fix a68ed2df7213). Consume the payload
  // first so this tests live EOF independently of that kernel race; queued
  // data plus EOF ordering is covered explicitly above.
  if (shutdown(sockets[1], SHUT_WR) != 0)
    co_return absl::InternalError("peer shutdown failed");
  read = co_await stream.ReadSomeBuffered(output);
  co_return Check(read.ok() && *read == 0,
                  "live EOF returns zero after the queue drains");
}

absl::Status CheckCloseDoesNotShrink(bycorf::Worker& worker) {
  int sockets[2];
  if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0,
                 sockets) != 0)
    return absl::InternalError("socketpair failed");
  absl::Cleanup close_peer = [&] { close(sockets[1]); };
  bycorf::Connection initial;
  initial.worker_ = &worker;
  initial.file_.fd_ = sockets[0];
  initial.closed_ = false;
  initial.recv_mode_ = bycorf::RecvMode::kOneShot;
  auto* connection = worker.AddConnection(std::move(initial));
  bycorf::TcpStream stream(connection);
  auto storage = stream.BorrowStorage();
  absl::Cleanup close_stream = [&] { (void)stream.Close(); };
  connection->read_buffer_.resize(1);
  auto& queue = connection->received_buffers_;
  const bycorf::ReceivedBuffer buffer{.buffer_id_ = 0, .size_ = 1};
  constexpr std::uint32_t capacity = 64;
  for (std::uint32_t i = 0; i < capacity; ++i) queue.push_back(buffer);
  while (queue.size() > capacity / 4) queue.pop_front();
  // Synthetic one-shot views do not borrow provided buffers. Leave the queue
  // one low-water pop before shrinking: the old close loop allocated 32 new
  // descriptors here even though it was about to discard every descriptor.
  for (std::uint32_t i = 0; i < capacity - 2; ++i) {
    queue.pop_front();
    queue.push_back(buffer);
  }
  auto status =
      Check(queue.size() == capacity / 4 && queue.capacity() == capacity,
            "close regression starts near the shrink threshold");
  if (!status.ok()) return status;
  status = stream.Close();
  if (!status.ok()) return status;
  return Check(
      connection->closed_ && queue.empty() && queue.capacity() == capacity,
      "close discards queued buffers without shrinking storage");
}

// Use real loopback TCP: AF_UNIX socket pairs do not model TCP RST.
bycorf::Task<absl::Status> CheckPeerClose(bycorf::Worker& worker, bool reset,
                                          bool buffered) {
  const int listener = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (listener < 0) co_return absl::ErrnoToStatus(errno, "socket listener");
  absl::Cleanup close_listener = [&] { close(listener); };
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  if (bind(listener, reinterpret_cast<sockaddr*>(&address), sizeof(address)) !=
          0 ||
      listen(listener, 1) != 0)
    co_return absl::ErrnoToStatus(errno, "listen");
  socklen_t length = sizeof(address);
  if (getsockname(listener, reinterpret_cast<sockaddr*>(&address), &length) !=
      0)
    co_return absl::ErrnoToStatus(errno, "getsockname");
  int peer = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (peer < 0) co_return absl::ErrnoToStatus(errno, "socket peer");
  absl::Cleanup close_peer = [&] {
    if (peer >= 0) close(peer);
  };
  if (connect(peer, reinterpret_cast<sockaddr*>(&address), sizeof(address)) !=
      0)
    co_return absl::ErrnoToStatus(errno, "connect");
  const int accepted =
      accept4(listener, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
  if (accepted < 0) co_return absl::ErrnoToStatus(errno, "accept");
  bycorf::Connection initial;
  initial.worker_ = &worker;
  initial.file_.fd_ = accepted;
  initial.closed_ = false;
  auto* connection = worker.AddConnection(std::move(initial));
  bycorf::TcpStream stream(connection);
  auto storage = stream.BorrowStorage();
  absl::Cleanup close_stream = [&] { (void)stream.Close(); };
  std::array<std::byte, 16> output;
  // Establish a live receive before closing; drain the payload so no unread
  // bytes can change a nominal FIN into a reset.
  auto status = Send(peer, "hello");
  if (!status.ok()) co_return status;
  auto read = co_await stream.ReadSome(output);
  if (!read.ok()) co_return read.status();
  if (*read != 5) co_return absl::InternalError("unexpected greeting size");
  if (reset) {
    linger option{1, 0};
    if (setsockopt(peer, SOL_SOCKET, SO_LINGER, &option, sizeof(option)) != 0)
      co_return absl::ErrnoToStatus(errno, "SO_LINGER");
  }
  close(std::exchange(peer, -1));
  if (buffered) {
    read = co_await stream.ReadSomeBuffered(output);
  } else {
    read = co_await stream.ReadSome(output);
  }
  if (!reset)
    co_return Check(read.ok() && *read == 0, "FIN returns successful EOF");
  status = Check(
      absl::IsUnavailable(read.status()),
      "RST returns unavailable; actual status: " + read.status().ToString());
  if (!status.ok()) co_return status;
  co_return Check(read.status().message() ==
                      absl::ErrnoToStatus(ECONNRESET, "recv failed").message(),
                  "RST preserves the kernel error diagnostic");
}

bycorf::Task<absl::Status> CheckPeerCloses(bycorf::Worker& worker) {
  for (bool buffered : {false, true}) {
    for (bool reset : {false, true}) {
      auto status = co_await CheckPeerClose(worker, reset, buffered);
      if (!status.ok()) co_return status;
    }
  }
  co_return absl::OkStatus();
}

bycorf::Task<absl::Status> AbortPendingSend(
    bycorf::Worker& worker, bycorf::TcpStream stream,
    bycorf::ConnectionStorageBorrow /*storage*/) {
  // Let io_uring submit the send against a full socket buffer before aborting.
  auto status = co_await bycorf::SleepFor(worker, 10ms);
  stream.Abort();
  co_return status;
}

bycorf::Task<absl::Status> CheckVectoredWrites(bycorf::Worker& worker) {
  int pair[2];
  if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, pair))
    co_return absl::ErrnoToStatus(errno, "socketpair");
  absl::Cleanup close_peer = [&] { close(pair[1]); };
  bycorf::Connection initial;
  initial.worker_ = &worker;
  initial.file_.fd_ = pair[0];
  initial.closed_ = false;
  auto* connection = worker.AddConnection(std::move(initial));
  bycorf::TcpStream stream(connection);
  auto storage = stream.BorrowStorage();
  absl::Cleanup close = [&] { (void)stream.Close(); };
  // Exercise both inline and larger descriptor lists on a real socket.
  char payload[] = "hello";
  const iovec vectors[] = {{payload, 1},     {},
                           {payload + 1, 1}, {payload + 2, 1},
                           {payload + 3, 1}, {payload + 4, 1}};
  auto status = co_await stream.WriteAllV(std::span(vectors).subspan(1, 1));
  if (!status.ok()) co_return status;
  status = co_await stream.WriteAllV(std::span(vectors).first(3));
  if (!status.ok()) co_return status;
  status = co_await stream.WriteAllV(vectors);
  if (!status.ok()) co_return status;
  char bytes[7];
  for (size_t n = 0; n < sizeof(bytes);) {
    const auto got = recv(pair[1], bytes + n, sizeof(bytes) - n, 0);
    if (got < 0 && errno == EINTR) continue;
    if (got <= 0) co_return absl::InternalError("incomplete gathered write");
    n += got;
  }
  co_return Check(std::string_view(bytes, sizeof(bytes)) == "hehello" &&
                      vectors[0].iov_base == payload && vectors[0].iov_len == 1,
                  "short and long gathered writes preserve caller buffers");
}

TEST(TcpBufferedRead, VectoredWrites) {
  bycorf::test::RunOnWorker(CheckVectoredWrites);
}

bycorf::Task<absl::Status> CheckBlockedSendAbort(bycorf::Worker& worker) {
  int pair[2];
  if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, pair))
    co_return absl::ErrnoToStatus(errno, "socketpair");
  absl::Cleanup close_peer = [&] { close(pair[1]); };
  bycorf::Connection initial;
  initial.worker_ = &worker;
  initial.file_.fd_ = pair[0];
  initial.closed_ = false;
  auto* connection = worker.AddConnection(std::move(initial));
  bycorf::TcpStream stream(connection);
  auto storage = stream.BorrowStorage();
  absl::Cleanup close = [&] { (void)stream.Close(); };
  std::array<std::byte, 16384> chunk{};
  while (send(pair[0], chunk.data(), chunk.size(), MSG_NOSIGNAL) >= 0) {
  }
  if (errno != EAGAIN) co_return absl::ErrnoToStatus(errno, "fill socket");
  worker.Spawn(AbortPendingSend(worker, bycorf::TcpStream(connection),
                                stream.BorrowStorage()));
  auto status = co_await stream.WriteAll(chunk);
  co_return Check(!status.ok() && !stream.IsOpen(),
                  "abort retires a blocked send while the peer stays open");
}

TEST(TcpBufferedRead, AbortRetiresBlockedSend) {
  bycorf::test::RunOnWorker(CheckBlockedSendAbort);
}

TEST(TcpBufferedRead, PeerCloseStatus) {
  bycorf::test::RunOnWorker(CheckPeerCloses);
}

TEST(TcpBufferedRead, OneShotPeerCloseStatus) {
  bycorf::test::RunOnWorker(CheckPeerCloses, {.recv_buffer_count_ = 0});
}

TEST(TcpBufferedRead, QueuedAndLiveReads) {
  bycorf::test::RunOnWorker(CheckReads<false>);
}

TEST(TcpBufferedRead, LiveReadRefreshesIdleTimeout) {
  bycorf::test::RunOnWorker(CheckReads<true>, {.idle_timeout_ms_ = 60000});
}

TEST(TcpBufferedRead, CloseDoesNotShrink) {
  bycorf::test::RunOnWorker(
      [](bycorf::Worker& worker) -> bycorf::Task<absl::Status> {
        co_return CheckCloseDoesNotShrink(worker);
      });
}

}  // namespace
