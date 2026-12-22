<!--
Copyright (C) 2026 EloqData Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Architecture

Bycorf is a Linux C++23 coroutine runtime. Applications provide services and
protocol handlers; the runtime owns worker threads, scheduling, connections,
and asynchronous I/O. Abseil supplies status types and spdlog supplies logging.

| Module | Responsibility | Document |
|---|---|---|
| Runtime | Worker lifecycle, coroutine scheduling, sleep coordination, cross-worker and foreign ingress | [Runtime](runtime.md) |
| I/O | Worker-owned shared io_uring, network/storage adapters, optional SPDK storage, shared DPDK environment | [I/O backends](io.md) |
| Networking | Listeners, streams, services, TLS, optional DPDK/FreeBSD IPv4 TCP | [Networking](networking.md) |
| RDMA | Worker-owned RC connections, SEND/RECV/READ/WRITE and immediate data with local queue backpressure, CM/QP lifecycle, bounded CQ polling, notifications and memory registration | [RDMA](rdma.md) |
| RPC | Framed request/reply protocol above streams | [RPC](rpc.md) |

Each connection and its coroutines have one worker owner. Key ownership and
application-level request routing may choose a different worker; that does not
move the connection. Cross-worker work returns to the awaiting coroutine's
worker before that coroutine uses its stream again.

`bycorf::core`, `bycorf::bycorf`, and `bycorf::io` alias the core library;
`bycorf::rpc` is a separate optional consumer of its public network primitives.
`BYCORF_KERNEL_BYPASS=ON` includes DPDK networking and SPDK storage together
in `bycorf::core`. The `bycorf::kernel` target always excludes both. Each
process uses one runtime throughout its dependency graph because the backend
selection affects public worker layouts.
Startup selection independently activates network and storage backends and
remains fixed for the process lifetime. Both default to io_uring even in a
bypass-capable build.
`BYCORF_ENABLE_RDMA` independently enables the RDMA facade, RC connections and
registration layer; resources are acquired only on explicit use.
The [prototype runbook](../dpdk-prototype.md) describes the DPDK configuration.

Architecture documents describe the current core model and stable tradeoffs.
Keep local algorithms and tuning details near code, operational commands in
the runbook, and change-specific motivation and measurements in review context.
