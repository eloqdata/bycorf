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

#ifndef BYCORF_NET_SERVER_H_
#define BYCORF_NET_SERVER_H_

#include <atomic>
#include <string>
#include <vector>

#include "absl/status/statusor.h"
#include "bycorf/net/service.h"
#include "bycorf/runtime/runtime.h"
#include "bycorf/runtime/worker.h"

namespace bycorf {

// Every worker receives the same scheduler, I/O and frame pool settings.
// Set inherited fields by assignment (C++ designators name direct members).
struct ServerOptions : WorkerOptions {
  std::string bind_ip_ = "0.0.0.0";
  // When non-empty, bind every service endpoint on every listed address.
  // Entries may be IPv4, IPv6, hostnames, or "*".
  std::vector<std::string> bind_addresses_;
  unsigned thread_count_ = 1;
  // Pin workers cyclically over cpu_ids_, or the inherited affinity if empty.
  bool pin_workers_ = true;
  std::vector<unsigned> cpu_ids_;
  bool reuse_port_ = true;
};

// Hosts one or more Services on a pool of independently scheduled workers. The
// Runtime owns the worker threads; the Server only spawns each registered
// service's Run on selected workers and coordinates shutdown. It is
// transport-agnostic — what a service does on a worker (TCP accept loop, UDP
// datagram loop, ...) is the service's business.
class Server {
 public:
  Server() = default;
  Server(const Server&) = delete;
  Server& operator=(const Server&) = delete;

  ~Server();

  // Register a service before Start(). Not owned; must outlive the Server.
  void AddService(Service* service);

  absl::Status Start(const ServerOptions& options);
  void StopAccepting() noexcept;
  void RequestStop() noexcept;
  void WaitUntilStopped();

  bool started() const noexcept { return started_; }
  bool stopped() const noexcept;
  int completion_fd() const noexcept;
  int exit_code() const noexcept;

 private:
  int RunWorker(unsigned index, Worker& worker);

  Runtime runtime_;
  ServerOptions options_{};
  std::vector<Service*> services_;
  std::atomic<bool> stop_requested_{false};
  std::atomic<bool> accepting_stopped_{false};
  std::atomic<unsigned> drained_workers_{0};
  std::atomic<unsigned> reclaimed_workers_{0};
  bool started_ = false;
  bool stopped_ = false;
};

}  // namespace bycorf

#endif  // BYCORF_NET_SERVER_H_
