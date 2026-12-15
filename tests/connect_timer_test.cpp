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

// Verification harness for the NuRaft-adapter prerequisite primitives:
//   - bycorf::ConnectTcp        (IORING_OP_CONNECT + deadline + loser cancel)
//   - bycorf::CancellableSleepFor (one-shot timer with a thread-safe cancel)
//   - bycorf::Runtime           (stop requests racing worker startup)
//   - bycorf::TcpService        (foreign stop before/after listener startup)
// Each asynchronous case owns one worker and reports assertions to GoogleTest.

#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <future>
#include <memory>
#include <string>
#include <string_view>
#include <thread>

#include "absl/status/status.h"
#include "bycorf/io/storage.h"
#include "bycorf/net/tcp_connect.h"
#include "bycorf/net/tcp_listener.h"
#include "bycorf/net/tcp_service.h"
#include "bycorf/net/tcp_stream.h"
#include "bycorf/runtime/worker.h"
#include "runtime_test.h"
#include "spdlog/spdlog.h"

namespace {

using namespace std::chrono_literals;

void CheckStopDuringStartup(bool before_init) {
  bycorf::Runtime runtime;
  std::promise<absl::Status> parked;
  auto ready = parked.get_future();
  std::promise<void> release;
  auto resume = release.get_future();
  runtime.Start(
      1,
      [&](unsigned, bycorf::Worker& worker) {
        // Hold startup at a known boundary so RequestStop wins the race on
        // every run, including hosts that normally schedule the worker first.
        if (before_init) {
          parked.set_value(absl::OkStatus());
          resume.wait();
        }
        bycorf::WorkerOptions options;
        options.recv_buffer_count_ = 64;
        const auto status = worker.Init(options);
        if (!before_init) {
          parked.set_value(status);
          resume.wait();
        }
        if (!status.ok()) return 1;
        worker.Run();
        worker.Shutdown();
        worker.DestroyDetachedTasks();
        return 0;
      },
      /*pin_workers=*/false);
  const auto initialized = ready.get();
  runtime.RequestStop();
  release.set_value();
  runtime.WaitUntilStopped();
  EXPECT_TRUE(initialized.ok() && runtime.exit_code() == 0)
      << (before_init ? "startup stop: before Worker::Init"
                      : "startup stop: after Init, before Run");
}

class StopCheckService final : public bycorf::TcpService {
 public:
  explicit StopCheckService(std::uint16_t port) : TcpService(port) {}

 private:
  bycorf::Task<absl::Status> Serve(bycorf::TcpStream) override {
    co_return absl::OkStatus();
  }
};

bycorf::Task<absl::Status> RunServiceAndNotify(
    StopCheckService& service, bycorf::Worker& worker,
    bycorf::ServiceContext ctx, std::promise<absl::Status>& finished) {
  auto status = co_await service.Run(worker, ctx);
  finished.set_value(status);
  co_return status;
}

bycorf::Task<absl::Status> NotifyServiceStarted(
    std::promise<absl::Status>& started) {
  started.set_value(absl::OkStatus());
  co_return absl::OkStatus();
}

void CheckTcpServiceStop(bool before_run) {
  const int reservation = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  socklen_t length = sizeof(address);
  const bool reserved =
      reservation >= 0 &&
      bind(reservation, reinterpret_cast<sockaddr*>(&address), length) == 0 &&
      getsockname(reservation, reinterpret_cast<sockaddr*>(&address),
                  &length) == 0;
  if (reservation >= 0) close(reservation);
  EXPECT_TRUE(reserved) << "TCP service stop: reserve loopback port";
  if (!reserved) return;

  StopCheckService service(ntohs(address.sin_port));
  service.Prepare(1);
  bycorf::Runtime runtime;
  std::promise<absl::Status> started, finished;
  auto ready = started.get_future();
  auto stopped = finished.get_future();
  std::promise<void> release;
  auto resume = release.get_future();
  runtime.Start(
      1,
      [&](unsigned id, bycorf::Worker& worker) {
        const auto status =
            worker.Init({.ring_entries_ = 2, .recv_buffer_count_ = 0});
        if (!status.ok()) {
          started.set_value(status);
          return 1;
        }
        if (before_run) {
          started.set_value(absl::OkStatus());
          resume.wait();
        }
        const std::array<std::string, 1> hosts{"127.0.0.1"};
        bycorf::ServiceContext ctx{
            .bind_addresses_ = hosts,
            .control_executor_ = runtime.GetForeignExecutor(id),
        };
        worker.SpawnRoot(RunServiceAndNotify(service, worker, ctx, finished));
        // Ready-queue ordering announces startup only after Run has entered
        // its accept wait. Stop then races an actual listener/SQ operation.
        if (!before_run) worker.Spawn(NotifyServiceStarted(started));
        worker.Run();
        worker.Shutdown();
        worker.DestroyDetachedTasks();
        return 0;
      },
      /*pin_workers=*/false);
  const bool initialized =
      ready.wait_for(5s) == std::future_status::ready && ready.get().ok();
  EXPECT_TRUE(initialized) << "TCP service stop: startup reached gate";
  service.Stop();
  service.Stop();
  if (before_run) release.set_value();
  std::promise<void> owner_marker;
  auto owner_reached = owner_marker.get_future();
  if (before_run) {
    // Keep the runtime alive until Run observes the earlier Stop. Forced
    // runtime teardown must not hide a lost stop-before-publication race.
    const bool completed =
        stopped.wait_for(5s) == std::future_status::ready && stopped.get().ok();
    EXPECT_TRUE(completed) << "TCP service stop: before Run publishes owner";
  } else {
    // Stop posts listener closure before this marker on the same ingress.
    // A consumed accept may still retain the socket until ring teardown, so
    // require owner-side dispatch here rather than completion of that accept.
    const bool posted = runtime.GetForeignExecutor(0).Notify(
        [&owner_marker]() noexcept { owner_marker.set_value(); });
    EXPECT_TRUE(posted &&
                owner_reached.wait_for(5s) == std::future_status::ready)
        << "TCP service stop: foreign close reaches owning worker";
  }
  runtime.RequestStop();
  runtime.WaitUntilStopped();
  EXPECT_TRUE(runtime.exit_code() == 0)
      << "TCP service stop: clean worker teardown";
}

std::int64_t ElapsedMs(std::chrono::steady_clock::time_point start) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::steady_clock::now() - start)
      .count();
}

// Cancels `handle` after `delay`; runs on the worker, so Cancel takes the
// prompt io_uring_prep_cancel path.
bycorf::Task<absl::Status> CancelAfterOnWorker(bycorf::Worker& worker,
                                               bycorf::TimerCancelHandle handle,
                                               std::chrono::nanoseconds delay) {
  (void)co_await bycorf::SleepFor(worker, delay);
  handle.Cancel();
  co_return absl::OkStatus();
}

bycorf::Task<absl::Status> CheckTimerFire(bycorf::Worker& worker) {
  auto timer = bycorf::CancellableSleepFor(worker, 100ms);
  const auto started = std::chrono::steady_clock::now();
  const absl::Status fired = co_await timer;
  EXPECT_TRUE(fired.ok()) << "timer fires with OkStatus";
  EXPECT_TRUE(ElapsedMs(started) >= 90) << "timer fire respects the deadline";
  co_return absl::OkStatus();
}

bycorf::Task<absl::Status> CheckTimerCancelOnWorker(bycorf::Worker& worker) {
  auto timer = bycorf::CancellableSleepFor(worker, 5s);
  bycorf::TimerCancelHandle handle = timer.CancelHandle();
  worker.Spawn(CancelAfterOnWorker(worker, handle, 50ms));
  const auto started = std::chrono::steady_clock::now();
  const absl::Status fired = co_await timer;
  EXPECT_TRUE(fired.code() == absl::StatusCode::kCancelled)
      << "on-worker cancel resolves kCancelled";
  // The pending timeout is pulled off the ring, so the resume is prompt
  // (~50ms), not at the 5s deadline.
  EXPECT_TRUE(ElapsedMs(started) < 2000) << "on-worker cancel resumes promptly";
  co_return absl::OkStatus();
}

bycorf::Task<absl::Status> CheckTimerCancelForeignThread(
    bycorf::Worker& worker) {
  auto timer = bycorf::CancellableSleepFor(worker, 800ms);
  bycorf::TimerCancelHandle handle = timer.CancelHandle();
  // NuRaft cancels from its own internal threads: the ring is single-issuer,
  // so only the flag is set and the late fire must resolve as a no-op
  // kCancelled at the original deadline.
  std::thread canceller([handle]() mutable {
    std::this_thread::sleep_for(50ms);
    handle.Cancel();
  });
  const auto started = std::chrono::steady_clock::now();
  const absl::Status fired = co_await timer;
  canceller.join();
  EXPECT_TRUE(fired.code() == absl::StatusCode::kCancelled)
      << "foreign-thread cancel resolves kCancelled";
  EXPECT_TRUE(ElapsedMs(started) >= 700)
      << "foreign-thread cancel: late fire is a no-op at the deadline";
  co_return absl::OkStatus();
}

bycorf::Task<absl::Status> CheckTimerCancelAfterFire(bycorf::Worker& worker) {
  auto timer = bycorf::CancellableSleepFor(worker, 30ms);
  bycorf::TimerCancelHandle handle = timer.CancelHandle();
  const absl::Status fired = co_await timer;
  EXPECT_TRUE(fired.ok()) << "timer fires before the cancel";
  // Cancel-after-fire and double cancel are safe no-ops on live shared state.
  handle.Cancel();
  handle.Cancel();
  bycorf::TimerCancelHandle empty;
  empty.Cancel();
  co_return absl::OkStatus();
}

bycorf::Task<absl::Status> CheckTimerCancelBeforeAwait(bycorf::Worker& worker) {
  auto timer = bycorf::CancellableSleepFor(worker, 5s);
  timer.CancelHandle().Cancel();
  const auto started = std::chrono::steady_clock::now();
  const absl::Status fired = co_await timer;
  EXPECT_TRUE(fired.code() == absl::StatusCode::kCancelled)
      << "cancel-before-await resolves kCancelled";
  EXPECT_TRUE(ElapsedMs(started) < 100)
      << "cancel-before-await never hits the ring";
  co_return absl::OkStatus();
}

absl::StatusOr<std::uint16_t> BoundPort(const bycorf::TcpListener& listener) {
  sockaddr_in address{};
  socklen_t length = sizeof(address);
  if (::getsockname(listener.NativeFd(), reinterpret_cast<sockaddr*>(&address),
                    &length) != 0) {
    return absl::Status(absl::StatusCode::kInternal, "getsockname failed");
  }
  return ntohs(address.sin_port);
}

// Connect success against a local listener, including an echo round trip to
// prove the registered Connection works, and cancellation of the pending
// deadline (a stray timeout firing later would close or corrupt the stream).
bycorf::Task<absl::Status> CheckConnectSuccess(bycorf::Worker& worker) {
  bycorf::TcpListener listener;
  absl::Status bound = listener.Bind(&worker, "127.0.0.1", 0);
  if (!bound.ok()) {
    ADD_FAILURE() << "connect-success: listener bind";
    co_return bound;
  }
  auto port = BoundPort(listener);
  if (!port.ok()) {
    ADD_FAILURE() << "connect-success: bound port";
    co_return port.status();
  }

  bycorf::TcpConnectCancellation cancellation;
  auto client = co_await bycorf::ConnectTcpCancellable(
      worker, "127.0.0.1", *port, 2s, &cancellation);
  cancellation.Cancel();
  cancellation.Cancel();
  EXPECT_TRUE(client.ok()) << "connect-success: ConnectTcp to local listener";
  if (!client.ok()) {
    co_return client.status();
  }
  auto accepted = co_await listener.Accept();
  EXPECT_TRUE(accepted.ok()) << "connect-success: listener accepts";
  if (!accepted.ok()) {
    co_return accepted.status();
  }
  bycorf::TcpStream server(*accepted);

  constexpr std::string_view kPing = "ping";
  absl::Status written = co_await client->WriteAll(std::span<const std::byte>(
      reinterpret_cast<const std::byte*>(kPing.data()), kPing.size()));
  EXPECT_TRUE(written.ok()) << "connect-success: client write";

  std::array<std::byte, 16> buffer{};
  auto server_read = co_await server.ReadSome(buffer);
  EXPECT_TRUE(server_read.ok() && *server_read == kPing.size() &&
              std::memcmp(buffer.data(), kPing.data(), kPing.size()) == 0)
      << "connect-success: server read";
  if (server_read.ok()) {
    absl::Status echoed = co_await server.WriteAll(
        std::span<const std::byte>(buffer.data(), *server_read));
    EXPECT_TRUE(echoed.ok()) << "connect-success: server echo";
  }
  auto client_read = co_await client->ReadSome(buffer);
  EXPECT_TRUE(client_read.ok() && *client_read == kPing.size() &&
              std::memcmp(buffer.data(), kPing.data(), kPing.size()) == 0)
      << "connect-success: client read echo";

  auto peer = client->PeerAddress();
  EXPECT_TRUE(peer.ok() && *peer == "127.0.0.1:" + std::to_string(*port))
      << "connect-success: peer address";

  server.Close().IgnoreError();
  client->Close().IgnoreError();
  listener.Close().IgnoreError();
  co_return absl::OkStatus();
}

// ECONNREFUSED: deterministic immediate failure — bind an ephemeral port,
// close the listener, then connect to it. Verifies failure cleanup (fd
// closed, both CQEs consumed, error mapped).
bycorf::Task<absl::Status> CheckConnectRefused(bycorf::Worker& worker) {
  bycorf::TcpListener listener;
  absl::Status bound = listener.Bind(&worker, "127.0.0.1", 0);
  if (!bound.ok()) {
    ADD_FAILURE() << "connect-refused: listener bind";
    co_return bound;
  }
  auto port = BoundPort(listener);
  listener.Close().IgnoreError();
  if (!port.ok()) {
    ADD_FAILURE() << "connect-refused: bound port";
    co_return port.status();
  }
  const auto started = std::chrono::steady_clock::now();
  auto client = co_await bycorf::ConnectTcp(worker, "127.0.0.1", *port, 5s);
  EXPECT_TRUE(!client.ok() &&
              client.status().code() == absl::StatusCode::kUnavailable)
      << "connect-refused: ECONNREFUSED maps to kUnavailable";
  EXPECT_TRUE(ElapsedMs(started) < 2000) << "connect-refused: fails fast";
  co_return absl::OkStatus();
}

// Deadline path: 10.255.255.1 is unreachable-but-routable here (default route
// exists, nobody answers), so the connect hangs until the 300ms deadline wins
// and cancels it.
bycorf::Task<absl::Status> CheckConnectTimeout(bycorf::Worker& worker) {
  const auto started = std::chrono::steady_clock::now();
  auto client =
      co_await bycorf::ConnectTcp(worker, "10.255.255.1", 17699, 300ms);
  const std::int64_t elapsed = ElapsedMs(started);
  if (!client.ok() &&
      client.status().code() == absl::StatusCode::kUnavailable) {
    // An environment without a route to 10/8 fails immediately with
    // ENETUNREACH instead of hanging; the timeout path is then not exercised.
    spdlog::warn(
        "[warn] connect-timeout: immediate unreachable after {}ms (no route "
        "to 10/8 in this environment)",
        elapsed);
    co_return absl::OkStatus();
  }
  EXPECT_TRUE(!client.ok() &&
              client.status().code() == absl::StatusCode::kDeadlineExceeded)
      << "connect-timeout: resolves kDeadlineExceeded";
  EXPECT_TRUE(elapsed >= 280 && elapsed < 10000)
      << "connect-timeout: deadline bounds the wait";
  co_return absl::OkStatus();
}

bycorf::Task<absl::Status> CheckConnectRejectsHostname(bycorf::Worker& worker) {
  auto client = co_await bycorf::ConnectTcp(worker, "localhost", 17699, 100ms);
  EXPECT_TRUE(!client.ok() &&
              client.status().code() == absl::StatusCode::kInvalidArgument)
      << "connect: non-numeric host is rejected without DNS";
  co_return absl::OkStatus();
}

// Regression: a connect that resolves long before its deadline must retire the
// pending timeout before resuming. Otherwise the deadline CQE later dispatches
// into the destroyed ConnectTcp frame (use-after-free). Every loop iteration
// builds and destroys a same-size ConnectTcp frame, so the coroutine frame
// pool recycles the previous one and scribbles over any stale timeout tag; the
// trailing sleep then keeps the worker alive past every armed deadline. A
// stale dispatch crashes here (garbage vtable); the fixed code leaves nothing
// pending and the sleep is silent.
bycorf::Task<absl::Status> CheckConnectFastFailDeadlineRetired(
    bycorf::Worker& worker) {
  bycorf::TcpListener listener;
  absl::Status bound = listener.Bind(&worker, "127.0.0.1", 0);
  if (!bound.ok()) {
    ADD_FAILURE() << "deadline-retired(fail): listener bind";
    co_return bound;
  }
  auto port = BoundPort(listener);
  listener.Close().IgnoreError();
  if (!port.ok()) {
    ADD_FAILURE() << "deadline-retired(fail): bound port";
    co_return port.status();
  }

  constexpr int kAttempts = 64;
  const auto started = std::chrono::steady_clock::now();
  for (int attempt = 0; attempt < kAttempts; ++attempt) {
    auto client = co_await bycorf::ConnectTcp(worker, "127.0.0.1", *port, 1s);
    if (client.ok() ||
        client.status().code() != absl::StatusCode::kUnavailable) {
      ADD_FAILURE() << "deadline-retired(fail): refused connect maps to "
                       "kUnavailable";
      co_return absl::OkStatus();
    }
  }
  EXPECT_TRUE(ElapsedMs(started) < 2000)
      << "deadline-retired(fail): refused loop stays fast";
  (void)co_await bycorf::SleepFor(worker, 1500ms);
  co_return absl::OkStatus();
}

// Success twin of the check above: the connect wins instantly against a live
// listener, so the loser-cancel must pull the 1s deadline off the ring before
// the frame is destroyed.
bycorf::Task<absl::Status> CheckConnectFastSuccessDeadlineRetired(
    bycorf::Worker& worker) {
  bycorf::TcpListener listener;
  absl::Status bound = listener.Bind(&worker, "127.0.0.1", 0);
  if (!bound.ok()) {
    ADD_FAILURE() << "deadline-retired(ok): listener bind";
    co_return bound;
  }
  auto port = BoundPort(listener);
  if (!port.ok()) {
    ADD_FAILURE() << "deadline-retired(ok): bound port";
    co_return port.status();
  }

  constexpr int kAttempts = 8;
  const auto started = std::chrono::steady_clock::now();
  for (int attempt = 0; attempt < kAttempts; ++attempt) {
    // The kernel completes the handshake against the listen backlog; no
    // userspace accept is needed for the connect to win instantly.
    auto client = co_await bycorf::ConnectTcp(worker, "127.0.0.1", *port, 1s);
    if (!client.ok()) {
      ADD_FAILURE() << "deadline-retired(ok): connect succeeds";
      co_return client.status();
    }
    client->Close().IgnoreError();
  }
  EXPECT_TRUE(ElapsedMs(started) < 2000)
      << "deadline-retired(ok): connect loop stays fast";
  (void)co_await bycorf::SleepFor(worker, 1500ms);

  for (int attempt = 0; attempt < kAttempts; ++attempt) {
    auto accepted = co_await listener.Accept();
    if (!accepted.ok()) {
      ADD_FAILURE() << "deadline-retired(ok): drain accepted sockets";
      break;
    }
    bycorf::TcpStream server(*accepted);
    server.Close().IgnoreError();
  }
  listener.Close().IgnoreError();
  co_return absl::OkStatus();
}

bycorf::Task<absl::Status> CancelConnectAfter(
    bycorf::Worker& worker,
    std::shared_ptr<bycorf::TcpConnectCancellation> cancellation) {
  (void)co_await bycorf::SleepFor(worker, 10ms);
  cancellation->Cancel();
  cancellation->Cancel();
  co_return absl::OkStatus();
}

bycorf::Task<absl::Status> CheckConnectCancellation(bycorf::Worker& worker) {
  bycorf::TcpConnectCancellation before;
  before.Cancel();
  auto cancelled = co_await bycorf::ConnectTcpCancellable(worker, "127.0.0.1",
                                                          1, 5s, &before);
  EXPECT_TRUE(!cancelled.ok() && absl::IsCancelled(cancelled.status()))
      << "connect: cancel before submission";

  // A full, zero-length listen backlog drops subsequent SYNs on loopback.
  // Exercise a real pending connect without relying on an external route or
  // privileged firewall rules. Keep the first connection queued until done.
  bycorf::TcpListener listener;
  auto bound = listener.Bind(&worker, "127.0.0.1", 0);
  if (!bound.ok()) co_return bound;
  EXPECT_TRUE(::listen(listener.NativeFd(), 0) == 0)
      << "connect-cancel: tiny backlog";
  auto port = BoundPort(listener);
  if (!port.ok()) co_return port.status();
  auto filler = co_await bycorf::ConnectTcp(worker, "127.0.0.1", *port, 1s);
  if (!filler.ok()) co_return filler.status();

  for (unsigned attempt = 0; attempt < 32; ++attempt) {
    auto cancellation = std::make_shared<bycorf::TcpConnectCancellation>();
    worker.Spawn(CancelConnectAfter(worker, cancellation));
    const auto started = std::chrono::steady_clock::now();
    auto client = co_await bycorf::ConnectTcpCancellable(
        worker, "127.0.0.1", *port, 1s, cancellation.get());
    EXPECT_TRUE(!client.ok() && absl::IsCancelled(client.status()))
        << "connect: pending attempt resolves Cancelled";
    EXPECT_TRUE(ElapsedMs(started) < 500)
        << "connect: cancellation beats deadline";
    if (client.ok()) client->Close().IgnoreError();
  }
  (void)co_await bycorf::SleepFor(worker, 1100ms);
  filler->Close().IgnoreError();
  listener.Close().IgnoreError();
  co_return absl::OkStatus();
}

TEST(ForeignExecutor, InPlaceSlotCanBeReusedFromCallback) {
  bycorf::Runtime runtime;
  runtime.Start(
      1,
      [](unsigned, bycorf::Worker& worker) {
        if (!worker.Init({.recv_buffer_count_ = 64}).ok()) return 1;
        worker.Run();
        worker.Shutdown();
        worker.DestroyDetachedTasks();
        return 0;
      },
      /*pin_workers=*/false);
  auto executor = runtime.GetForeignExecutor(0);
  struct Callback {
    bycorf::ForeignExecutor executor;
    bycorf::ForeignExecutor::NotificationSlot<Callback>* slot;
    std::unique_ptr<unsigned> remaining;
    std::atomic<unsigned>& calls;
    void operator()() noexcept {
      ++calls;
      if (--*remaining)
        EXPECT_TRUE(executor.NotifyInPlace(*slot, std::move(*this)));
    }
  };
  bycorf::ForeignExecutor::NotificationSlot<Callback> slot;
  std::atomic<unsigned> calls{0};
  EXPECT_TRUE(executor.NotifyInPlace(
      slot, Callback{executor, &slot, std::make_unique<unsigned>(256), calls}));
  executor.WaitUntilIdle();
  EXPECT_EQ(calls.load(), 256u);
  runtime.RequestStop();
  runtime.WaitUntilStopped();
  EXPECT_FALSE(executor.NotifyInPlace(
      slot, Callback{executor, &slot, std::make_unique<unsigned>(1), calls}));
  EXPECT_EQ(calls.load(), 256u);
}

TEST(ForeignExecutor, InPlaceExitDestroysUnconsumedNotification) {
  bycorf::Runtime runtime;
  std::promise<void> stop;
  auto exit = stop.get_future();
  runtime.Start(
      1,
      [&](unsigned, bycorf::Worker&) {
        exit.wait();
        return 1;
      },
      /*pin_workers=*/false);
  auto executor = runtime.GetForeignExecutor(0);
  auto value = std::make_shared<int>(0);
  std::weak_ptr<int> weak = value;
  auto fn = [resource = std::move(value)]() noexcept { ADD_FAILURE(); };
  bycorf::ForeignExecutor::NotificationSlot<decltype(fn)> slot;
  EXPECT_TRUE(executor.NotifyInPlace(slot, std::move(fn)));
  EXPECT_FALSE(weak.expired());
  stop.set_value();
  runtime.WaitUntilStopped();
  executor.WaitUntilIdle();
  EXPECT_TRUE(weak.expired());
}

TEST(ForeignExecutor, WorkerExitReleasesAcceptedCallbacksWithoutRunningThem) {
  bycorf::Runtime runtime;
  std::promise<void> stop;
  auto exit = stop.get_future();
  runtime.Start(
      1,
      [&](unsigned, bycorf::Worker&) {
        exit.wait();
        return 1;
      },
      /*pin_workers=*/false);
  auto executor = runtime.GetForeignExecutor(0);
  auto resource = std::make_shared<int>(0);
  std::weak_ptr<int> capture = resource;
  EXPECT_TRUE(executor.Notify([resource = std::move(resource)]() noexcept {
    ADD_FAILURE() << "callback ran after worker failure";
  }));
  EXPECT_FALSE(capture.expired());
  stop.set_value();
  runtime.WaitUntilStopped();
  EXPECT_TRUE(capture.expired());
  executor.WaitUntilIdle();
  EXPECT_EQ(runtime.exit_code(), 1);
}

TEST(ForeignExecutor, RejectsPublicationThatLosesRaceWithWorkerExit) {
  bycorf::Runtime runtime;
  std::promise<void> stop;
  auto exit = stop.get_future();
  runtime.Start(
      1,
      [&](unsigned, bycorf::Worker&) {
        exit.wait();
        return 1;
      },
      /*pin_workers=*/false);
  auto executor = runtime.GetForeignExecutor(0);
  // The payload moves into its envelope after the admission check but before
  // publication. Force the worker to finish in that exact window.
  struct LatePost {
    bycorf::Runtime& runtime;
    std::promise<void>& stop;
    LatePost(bycorf::Runtime& r, std::promise<void>& s) : runtime(r), stop(s) {}
    LatePost(LatePost&& other) noexcept
        : runtime(other.runtime), stop(other.stop) {
      stop.set_value();
      runtime.WaitUntilStopped();
    }
    void operator()() noexcept { ADD_FAILURE(); }
  };
  EXPECT_FALSE(executor.Notify(LatePost(runtime, stop)));
  executor.WaitUntilIdle();
}

TEST(ForeignExecutor, ConcurrentMoveOnlyCallbacksCompleteInProducerOrder) {
  bycorf::Runtime runtime;
  runtime.Start(
      1,
      [](unsigned, bycorf::Worker& worker) {
        const auto status = worker.Init({.recv_buffer_count_ = 64});
        if (!status.ok()) return 1;
        worker.Run();
        worker.Shutdown();
        worker.DestroyDetachedTasks();
        return 0;
      },
      /*pin_workers=*/false);
  auto executor = runtime.GetForeignExecutor(0);
  constexpr unsigned kCount = 512;
  std::array<unsigned, 8> next{};
  std::array<std::thread, 8> producers;
  for (unsigned i = 0; i < producers.size(); ++i) {
    producers[i] = std::thread([&, i] {
      for (unsigned j = 0; j < kCount; ++j) {
        ASSERT_TRUE(executor.Notify(
            [&, i, seq = std::make_unique<unsigned>(j)]() noexcept {
              EXPECT_EQ(*seq, next[i]++);
            }));
      }
    });
  }
  for (auto& producer : producers) producer.join();
  executor.WaitUntilIdle();
  for (auto count : next) EXPECT_EQ(count, kCount);
  runtime.RequestStop();
  EXPECT_FALSE(executor.Notify([]() noexcept {}));
  runtime.WaitUntilStopped();
  EXPECT_EQ(runtime.exit_code(), 0);
}

TEST(RuntimeStartup, StopBeforeWorkerInit) { CheckStopDuringStartup(true); }
TEST(RuntimeStartup, StopBeforeWorkerRun) { CheckStopDuringStartup(false); }
TEST(TcpServiceStop, BeforeRun) { CheckTcpServiceStop(true); }
TEST(TcpServiceStop, AfterListenerStartup) { CheckTcpServiceStop(false); }

TEST(Timer, Fire) {
  bycorf::test::RunOnWorker(CheckTimerFire, {.recv_buffer_count_ = 64});
}

TEST(Timer, CancelOnWorker) {
  bycorf::test::RunOnWorker(CheckTimerCancelOnWorker,
                            {.recv_buffer_count_ = 64});
}

TEST(Timer, CancelForeignThread) {
  bycorf::test::RunOnWorker(CheckTimerCancelForeignThread,
                            {.recv_buffer_count_ = 64});
}

TEST(Timer, CancelAfterFire) {
  bycorf::test::RunOnWorker(CheckTimerCancelAfterFire,
                            {.recv_buffer_count_ = 64});
}

TEST(Timer, CancelBeforeAwait) {
  bycorf::test::RunOnWorker(CheckTimerCancelBeforeAwait,
                            {.recv_buffer_count_ = 64});
}

TEST(Connect, Success) {
  bycorf::test::RunOnWorker(CheckConnectSuccess, {.recv_buffer_count_ = 64});
}

TEST(Connect, Cancellation) {
  bycorf::test::RunOnWorker(CheckConnectCancellation,
                            {.recv_buffer_count_ = 64});
}

TEST(Connect, Refused) {
  bycorf::test::RunOnWorker(CheckConnectRefused, {.recv_buffer_count_ = 64});
}

TEST(Connect, Timeout) {
  bycorf::test::RunOnWorker(CheckConnectTimeout, {.recv_buffer_count_ = 64});
}

TEST(Connect, RejectsHostname) {
  bycorf::test::RunOnWorker(CheckConnectRejectsHostname,
                            {.recv_buffer_count_ = 64});
}

TEST(Connect, FastFailDeadlineRetired) {
  bycorf::test::RunOnWorker(CheckConnectFastFailDeadlineRetired,
                            {.recv_buffer_count_ = 64});
}

TEST(Connect, FastSuccessDeadlineRetired) {
  bycorf::test::RunOnWorker(CheckConnectFastSuccessDeadlineRetired,
                            {.recv_buffer_count_ = 64});
}

}  // namespace
