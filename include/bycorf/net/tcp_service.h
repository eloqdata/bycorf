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

#ifndef BYCORF_NET_TCP_SERVICE_H_
#define BYCORF_NET_TCP_SERVICE_H_

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "absl/status/statusor.h"
#include "bycorf/net/connection.h"
#include "bycorf/net/service.h"
#include "bycorf/net/tcp_listener.h"
#include "bycorf/net/tcp_stream.h"
#include "bycorf/net/tls.h"
#include "bycorf/runtime/task.h"

namespace bycorf {

class Worker;

// A Service that listens on one TCP port and serves each accepted connection.
// It owns a listener per worker (bound with SO_REUSEPORT) and runs the accept
// loop; subclasses implement the per-connection protocol in Serve(). Concrete
// protocols (e.g. Redis) derive from this and override Serve. Protocols that
// need pre-TLS admission control may also override the connection lifecycle
// hooks; TcpService itself does not impose a connection limit.
class TcpService : public Service {
 public:
  explicit TcpService(std::uint16_t port, int backlog = 128)
      : port_(port), backlog_(backlog) {
    if (port != 0) endpoints_.push_back(Endpoint{port, nullptr});
  }

  std::uint16_t port() const noexcept { return port_; }
  // Configure an additional local stream listener before Prepare().
  void SetUnixSocket(std::string path) { unix_socket_path_ = std::move(path); }
  void AddTlsEndpoint(std::uint16_t port, std::shared_ptr<TlsContext> context);

  void Prepare(unsigned thread_count) override;
  Task<absl::Status> Run(Worker& worker, ServiceContext ctx) override;
  void Stop() noexcept override;

 protected:
  // Runs on the accepting worker before registration or TLS setup. Returning
  // false makes TcpService close the raw socket. For every true return,
  // OnConnectionClosed() is called exactly once, including when registration
  // or TLS setup fails, so implementations can safely own admission counters.
  virtual bool AdmitConnection(int, bool) noexcept { return true; }
  virtual void OnConnectionClosed() noexcept {}

  // Handles one accepted connection. The framework closes the connection after
  // this returns (unless already closed by the protocol).
  virtual Task<absl::Status> Serve(TcpStream stream) = 0;

 private:
  struct Endpoint {
    std::uint16_t port_ = 0;
    std::shared_ptr<TlsContext> tls_;
  };
  struct BoundListener {
    std::unique_ptr<TcpListener> listener_;
    std::shared_ptr<TlsContext> tls_;
    std::string display_;
  };
  struct WorkerListeners {
    std::vector<BoundListener> values_;
  };
  struct WorkerControl {
    ForeignExecutor executor_;
    Worker* worker_ = nullptr;
    // Both handles are written once before publication and stay immutable
    // for the runtime lifetime. Stop never reads worker-owned listeners.
    std::atomic<bool> ready_{false};
  };

  void CloseListeners(unsigned worker_id) noexcept;
  absl::Status StartSession(Worker& worker, Connection connection,
                            std::shared_ptr<TlsContext> tls);
  Task<absl::Status> RunSession(Worker& worker, Connection* connection,
                                std::shared_ptr<TlsContext> tls,
                                ConnectionStorageBorrow borrow);
  Task<absl::Status> AcceptLoop(Worker& worker, BoundListener* bound);

  std::uint16_t port_;
  int backlog_;
  std::vector<Endpoint> endpoints_;
  std::vector<WorkerListeners> listeners_;  // one collection per worker
  unsigned thread_count_ = 0;
  struct ClosePreparedListener {
    void operator()(TcpListener* listener) const noexcept {
      listener->Close().IgnoreError();
      delete listener;
    }
  };
  std::unique_ptr<TcpListener, ClosePreparedListener> prepared_unix_listener_;
  std::string unix_socket_path_;
  std::vector<unsigned> session_workers_;
  std::atomic<std::uint64_t> next_connection_worker_{0};
  std::atomic<bool> stopping_{false};
  std::unique_ptr<WorkerControl[]> controls_;

  // TODO: If long-lived connections develop uneven workloads after this
  // accept-time placement, add request-boundary live migration. It must first
  // cancel and drain the old worker's multishot recv and provided buffers.
};

}  // namespace bycorf

#endif  // BYCORF_NET_TCP_SERVICE_H_
