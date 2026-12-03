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

#ifndef BYCORF_NET_TCP_STREAM_H_
#define BYCORF_NET_TCP_STREAM_H_

#include <linux/time_types.h>
#include <sys/socket.h>
#include <sys/uio.h>

#include <chrono>
#include <coroutine>
#include <cstddef>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "absl/status/statusor.h"
#include "bycorf/io/completion.h"
#include "bycorf/net/connection.h"
#include "bycorf/runtime/task.h"

namespace bycorf {

class TlsContext;
class TlsState;

// Raw socket operations are awaitables rather than Task-returning wrappers,
// so they live directly in the awaiting coroutine frame.
class ReadOperation final : public IoCompletion {
 public:
  ReadOperation(Connection* connection, std::span<std::byte> buffer,
                bool drain_buffered = false) noexcept;
  ReadOperation(const ReadOperation&) = delete;
  ReadOperation& operator=(const ReadOperation&) = delete;
  ReadOperation(ReadOperation&&) = delete;
  ReadOperation& operator=(ReadOperation&&) = delete;

  bool await_ready() const noexcept { return false; }
  bool await_suspend(std::coroutine_handle<> awaiting);
  absl::StatusOr<std::size_t> await_resume() noexcept;
  void Complete(Worker& worker, int result, unsigned flags) override;

 private:
  Connection* connection_ = nullptr;
  std::span<std::byte> buffer_;
  std::optional<absl::Status> immediate_status_;
  std::optional<std::size_t> immediate_result_;
  bool drain_buffered_ = false;
};

namespace detail {

// Keep transport readiness and recycling shared across consumer types.
class ReceiveVisit {
 public:
  bool await_ready() const noexcept { return false; }
  bool await_suspend(std::coroutine_handle<> awaiting);

 protected:
  explicit ReceiveVisit(Connection* connection) : connection_(connection) {}
  absl::StatusOr<std::span<const std::byte>> Front() const;
  void ConsumeFront();

 private:
  Connection* connection_;
  std::optional<absl::Status> immediate_status_;
};

template <typename Consumer>
class VisitReadOperation final : public ReceiveVisit {
 public:
  VisitReadOperation(Connection* connection, Consumer&& consume)
      : ReceiveVisit(connection), consume_(std::forward<Consumer>(consume)) {}

  absl::StatusOr<std::size_t> await_resume() {
    auto bytes = Front();
    if (!bytes.ok()) return bytes.status();
    const auto size = bytes->size();
    if (size != 0) {
      // The queue owns this span until the synchronous consumer returns.
      consume_(*bytes);
      ConsumeFront();
    }
    return size;
  }

 private:
  Consumer consume_;
};

}  // namespace detail

class WriteOperation final : public IoCompletion {
 public:
  WriteOperation(Connection* connection,
                 std::span<const std::byte> buffer) noexcept;
  WriteOperation(const WriteOperation&) = delete;
  WriteOperation& operator=(const WriteOperation&) = delete;
  WriteOperation(WriteOperation&&) = delete;
  WriteOperation& operator=(WriteOperation&&) = delete;

  bool await_ready() const noexcept { return buffer_.empty(); }
  bool await_suspend(std::coroutine_handle<> awaiting);
  absl::StatusOr<std::size_t> await_resume() noexcept;
  void Complete(Worker& worker, int result, unsigned flags) override;

 private:
  Connection* connection_ = nullptr;
  std::span<const std::byte> buffer_;
  int result_ = 0;
};

class WriteVOperation final : public IoCompletion {
 public:
  WriteVOperation(Connection* connection,
                  std::span<const iovec> buffers) noexcept;
  WriteVOperation(const WriteVOperation&) = delete;
  WriteVOperation& operator=(const WriteVOperation&) = delete;
  WriteVOperation(WriteVOperation&&) = delete;
  WriteVOperation& operator=(WriteVOperation&&) = delete;

  bool await_ready() const noexcept { return buffers_.empty(); }
  bool await_suspend(std::coroutine_handle<> awaiting);
  absl::StatusOr<std::size_t> await_resume() noexcept;
  void Complete(Worker& worker, int result, unsigned flags) override;

 private:
  Connection* connection_ = nullptr;
  std::span<const iovec> buffers_;
  msghdr message_{};
  int result_ = 0;
};

// Outbound async connect (IORING_OP_CONNECT) on a not-yet-registered fd, raced
// against an optional deadline. The awaitable owns both SQEs; the first
// completion to arrive submits io_uring_prep_cancel for the loser, and the
// awaiting coroutine resumes only after BOTH completions are consumed — so the
// kernel never references this frame after await_resume. A non-positive
// timeout disables the deadline. Success resolves to OkStatus; a lost race to
// kDeadlineExceeded.
class ConnectOperation final : public IoCompletion {
 public:
  ConnectOperation(Worker& worker, int fd, const sockaddr* address,
                   socklen_t address_length,
                   std::chrono::nanoseconds timeout) noexcept;
  ConnectOperation(const ConnectOperation&) = delete;
  ConnectOperation& operator=(const ConnectOperation&) = delete;
  ConnectOperation(ConnectOperation&&) = delete;
  ConnectOperation& operator=(ConnectOperation&&) = delete;

  bool await_ready() const noexcept { return false; }
  bool await_suspend(std::coroutine_handle<> awaiting);
  absl::Status await_resume();
  void Complete(Worker& worker, int result, unsigned flags) override;

 private:
  // The timeout SQE carries this tag (not `this`) so its CQE is
  // distinguishable from the connect CQE at dispatch.
  class TimeoutTag final : public IoCompletion {
   public:
    explicit TimeoutTag(ConnectOperation* owner) noexcept : owner_(owner) {}
    void Complete(Worker& worker, int result, unsigned flags) override;

   private:
    ConnectOperation* owner_ = nullptr;
  };

  void OnTimeoutComplete(Worker& worker, int result);
  void CancelLoser(Worker& worker, IoCompletion* loser);
  void MaybeResume(Worker& worker);

  Worker* worker_ = nullptr;
  int fd_ = -1;
  sockaddr_storage address_{};
  socklen_t address_length_ = 0;
  __kernel_timespec timeout_{};
  TimeoutTag timeout_tag_{this};
  std::optional<absl::Status> immediate_status_;
  int connect_result_ = 0;
  bool has_timeout_ = false;
  bool connect_done_ = false;
  // Invariant: true ⟺ no timeout CQE is outstanding. Set from whether the
  // deadline is armed at construction — arming the deadline while this stays
  // true skips the loser cancel and lets the timeout CQE dispatch into a
  // destroyed frame.
  bool timeout_done_ = false;
  bool loser_cancel_submitted_ = false;
  bool resumed_ = false;
};

class TcpStream {
 public:
  TcpStream() = default;
  explicit TcpStream(Connection* connection)
      : connection_(connection),
        tls_(connection == nullptr ? nullptr : connection->tls_state_) {}

  TcpStream(TcpStream&&) noexcept = default;
  TcpStream& operator=(TcpStream&&) noexcept = default;

  TcpStream(const TcpStream&) = delete;
  TcpStream& operator=(const TcpStream&) = delete;

  bool IsOpen() const noexcept;
  int NativeFd() const noexcept;
  // Snapshot on the owner worker immediately before starting a new exchange.
  // True only when the open, idle stream has no queued socket or TLS input.
  // An armed read may hide an undispatched completion, so configure one-shot
  // reads before using this check. The peer can still close or send later.
  bool IsIdleForReuse() const noexcept;
  // Pin Connection storage while session users can suspend after Close().
  // Acquire on the owning worker before the first suspension; destroying the
  // guard releases storage only, without closing or extending the transport.
  [[nodiscard]] ConnectionStorageBorrow BorrowStorage() const noexcept {
    return MakeConnectionStorageBorrow(connection_);
  }
  // Observe transport disconnect without consuming application bytes. The
  // callback runs on this connection's worker and remains installed until it
  // is cleared or the one-shot disconnect event fires.
  absl::Status SetPeerDisconnectCallback(
      Connection::PeerDisconnectCallback callback, void* context) noexcept;
  void ClearPeerDisconnectCallback() noexcept;
  // Numeric peer endpoint. IPv6 uses [host]:port so callers can pass the
  // result back as an unambiguous endpoint.
  absl::StatusOr<std::string> PeerAddress() const;

  // Select whether the transport may prefetch multiple receive buffers while
  // the application is not reading. Must be configured before the first read.
  // Disabling read-ahead provides socket-level backpressure for protocols
  // with their own bounded ingress queues.
  absl::Status SetReadAhead(bool enabled) noexcept;

  // Borrowed operations for protocols that keep the connection in plaintext.
  // Await each operation on the owner worker, before closing the stream or
  // starting TLS. The view does not extend connection storage lifetime.
  class PlaintextView {
   public:
    // Read from the front receive buffer, returning zero at EOF.
    ReadOperation ReadSome(std::span<std::byte> buffer) const noexcept {
      return ReadOperation(connection_, buffer);
    }
    // Wait for one received chunk, visit it synchronously, then recycle it.
    // The consumer must live through the await, must not reenter the stream,
    // and may use the bytes only during its call. EOF returns zero without
    // invoking the consumer.
    template <typename Consumer>
    auto VisitSome(Consumer&& consume) const {
      return detail::VisitReadOperation<Consumer>(
          connection_, std::forward<Consumer>(consume));
    }
    // Send a prefix. Keep the source alive through completion.
    WriteOperation WriteSome(std::span<const std::byte> buffer) const noexcept {
      return WriteOperation(connection_, buffer);
    }

   private:
    friend class TcpStream;
    explicit PlaintextView(Connection* connection) : connection_(connection) {}
    Connection* connection_;
  };

  // Acquire once for a plaintext session to await I/O in the session frame.
  std::optional<PlaintextView> GetPlaintextView() const noexcept {
    // Another handle to this connection can have negotiated TLS.
    if (!IsOpen() || IsTls() || connection_->tls_state_) return std::nullopt;
    return PlaintextView(connection_);
  }

  // Read application bytes, decrypting them when TLS is active.
  Task<absl::StatusOr<std::size_t>> ReadSome(std::span<std::byte> buffer);
  // Wait for initial data, then copy currently queued receive buffers up to
  // buffer.size(). Never wait to fill the destination; its size bounds work
  // in this call, so callers should limit it for scheduling fairness. TLS
  // retains ReadSome's decrypted-read behavior without draining raw buffers.
  // EOF returns zero after queued bytes drain. An error after partial copying
  // is reported on the next read, preserving the successful byte prefix.
  Task<absl::StatusOr<std::size_t>> ReadSomeBuffered(
      std::span<std::byte> buffer);
  Task<absl::StatusOr<std::size_t>> WriteSome(
      std::span<const std::byte> buffer);
  Task<absl::StatusOr<std::size_t>> WriteSomeV(std::span<const iovec> buffers);
  Task<absl::Status> WriteAll(std::span<const std::byte> buffer);
  Task<absl::Status> WriteAllV(std::span<const iovec> buffers);

  Task<absl::Status> StartTls(const std::shared_ptr<TlsContext>& context,
                              bool server, std::string_view peer_name = {});
  Task<absl::Status> ShutdownTls();
  bool IsTls() const noexcept { return tls_ != nullptr; }
  // Returns all URI subjectAltName values from the verified peer
  // certificate. Available only after a successful TLS handshake.
  absl::StatusOr<std::vector<std::string>> PeerCertificateUriSans() const;

  // A paused stream may transfer its TLS state alongside a duplicated fd.
  // The caller must ensure no read/write coroutine is still in flight.
  std::shared_ptr<TlsState> TakeTlsState() noexcept;
  void AttachTlsState(std::shared_ptr<TlsState> state) noexcept;

  // Stop and drain the connection's recv operation without closing its fd.
  // This is required before moving a live socket to another worker because a
  // multishot recv otherwise remains attached to the old worker and can steal
  // bytes after the fd is duplicated.
  Task<absl::Status> PauseRead();

  // Interrupt both directions and close a stream owned exclusively by the
  // caller. A duplicated kernel socket shares shutdown. Join pending I/O
  // before freeing its buffers or releasing the stream's storage borrow.
  void Abort() noexcept;
  absl::Status Close() noexcept;

 private:
  friend class TlsState;

  ReadOperation ReadRawSome(std::span<std::byte> buffer) noexcept;
  WriteOperation WriteRawSome(std::span<const std::byte> buffer) noexcept;
  WriteVOperation WriteRawSomeV(std::span<const iovec> buffers) noexcept;
  Task<absl::Status> WriteRawAll(std::span<const std::byte> buffer);

  Connection* connection_ = nullptr;
  std::shared_ptr<TlsState> tls_;
};

// Connect a TCP stream to a numeric IPv4/IPv6 address (no DNS). Creates the
// socket (TCP_NODELAY, nonblocking), drives the selected network backend under
// the deadline, and on success registers the fd as a Connection on `worker` —
// mirroring the accept-side registration flow. Must be awaited on `worker`.
// On any failure the fd is closed; a lost deadline yields kDeadlineExceeded.
// The DPDK backend supports IPv4 and keeps the connection on this worker.
Task<absl::StatusOr<TcpStream>> ConnectTcp(Worker& worker, std::string_view ip,
                                           std::uint16_t port,
                                           std::chrono::nanoseconds timeout);

}  // namespace bycorf

#endif  // BYCORF_NET_TCP_STREAM_H_
