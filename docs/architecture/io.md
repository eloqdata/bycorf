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

# I/O backends

`Worker` owns one `IoUringBackend` for kernel sockets, file I/O, completion
delivery, timers, and MSG_RING/eventfd wakeups. Its `NetBackend<Worker>` and
`StorageBackend<Worker>` facades share that ring. The independently optional
`RdmaBackend<Worker>` also uses this ring for channel readiness. Network receive
buffers, registered storage buffers and RDMA registrations have separate
lifecycles; see [RDMA ownership](rdma.md). Linux TCP uses
provided-buffer multishot receives with a per-connection one-shot fallback.

`BYCORF_KERNEL_BYPASS` is the single build option for DPDK networking and SPDK
storage in `bycorf::core`. It defaults to off. When enabled, applications
that link `bycorf::kernel` use a separate build of the same runtime sources
with both capabilities disabled. Otherwise the targets share one library.
Applications select network and storage independently through
`ConfigureIoBackends` before workers or storage initialization. The defaults are
kernel networking and io_uring storage, even when both capabilities are linked.
Selection freezes at first use for the process lifetime; changing it after
allocation or runtime startup fails. This preserves DMA allocator identity,
registered-resource ownership and native TCP state. Unsupported capabilities
fail explicitly rather than falling back.

`NetBackend` selects kernel networking or the DPDK adapter; `StorageBackend`
selects kernel storage or SPDK. Only selected adapters acquire resources.
The worker explicitly polls the shared ring, native network work, and polled
storage, then bounded RDMA CQ work. It flushes native network output before submitting the shared ring.
Network polling and flushing advance only DPDK work; storage polling advances
only SPDK. Kernel TCP and storage progress through the worker's ring calls.
On DPDK workers the flush skips the kernel entry when the submission queue
is fully consumed and the ring flags report neither deferred task work nor
completion overflow. The owner still checks the completion queue on each
round, including directly posted MSG_RING wakes. A queued submission, a
partial submission, or deferred kernel work keeps the normal enter path.
Network adapters supply notification preparation, idle checks,
deadlines, and cleanup to the [worker sleep protocol](runtime.md#sleep-and-wakeups).
The worker enters the ring's blocking wait; adapters never block independently.

The ring outlives all facades. RDMA stops admission before ring shutdown but
retains channel polls until the ring has quiesced; it then retires remaining
RDMA events and connection resources. Exported registration handles retain
their PD/context independently. The worker initializes the ring first, stops
storage and networking in that order, then shuts the ring down. Storage dispatch
remains valid through shutdown completion draining; SPDK callbacks use the owning
worker's TLS to reach its storage adapter. Kernel registrations remain live
until ring shutdown quiesces kernel access.

Each io_uring backend owns a FIFO for accepted operations awaiting submission
space. Successful admission does not mean the kernel has received the request.
The backend retains its prepared descriptor; the caller retains the completion
tag, referenced buffers and parameter storage, and any registered resources
until the operation's terminal completion. Submission and completion polling
advance the queue on its owner worker, without dispatching completions inside
an operation's submission call. Unsubmitted operations veto worker sleep even
when no earlier request can produce a completion.

Cancellation preserves this ownership boundary: a queued operation retires
through deferred completion, while an issued operation remains live until its
terminal kernel completion. Cancelling a request does not itself release its
caller's state. Connection and listener close cancel their unsubmitted socket
operations before releasing the native descriptor, preventing deferred work
from reaching a reused descriptor. Other raw-descriptor callers retain their
descriptor until completion. Backend shutdown removes deferred work and
quiesces kernel access before the worker destroys suspended coroutine frames.

SPDK storage uses DMA buffers, NVMe namespaces and worker-owned queue pairs.
Accepted commands that encounter temporary SPDK request-descriptor exhaustion
wait on their queue pair's FIFO, whose storage grows independently of other
queue pairs' capacity. Completion polling retries them; the backend releases
its saved submission parameters once SPDK accepts the command. SPDK returns
the caller's completion tag directly through its callback context. Each
unfinished storage operation has a distinct tag, which retains its expected
successful result; the caller keeps the tag and buffers alive until completion.
The completion callback may reuse or destroy the tag. Polling and shutdown
drains retain the owning worker's thread-local context for completion dispatch.
Accepted and deferred SPDK commands require polling and veto worker sleep
until they retire; they also participate in close and shutdown accounting.
Submission errors that cannot make progress through a completion are reported
to the caller. Kernel storage uses ordinary aligned buffers and the shared
ring's completion path without SPDK polling.

As with the NVMe FLUSH command, SPDK durability barriers cover previously
completed writes; callers await data writes before requesting a barrier. Controllers that report
no volatile write cache already make completed writes durable, so their no-op
FLUSH completes through the worker's deferred completion queue.

Synchronous startup metadata I/O is exposed under `bycorf::spdk::sync` and uses
temporary controller queue pairs before worker queues are created. Callers can
supply existing DMA buffers for direct reads and writes without intermediate
allocation or copying; helpers for ordinary memory allocate and copy a temporary
DMA image. These startup calls serialize on the controller's metadata mutex and
complete before their buffers can be reused. Releasing metadata queue pairs ends
this phase. Worker request and shutdown paths use the asynchronous backend.
After all workers stop, a new startup probe reacquires one metadata queue pair
per cached controller. Worker opens never reacquire released metadata queues.

Either accelerator can initialize the one process-wide DPDK EAL, through the
shared `spdk_env_init` wrapper. Calling this wrapper alone does not activate
SPDK storage. The complete device allowlist and memory configuration must be
supplied before the first user initializes EAL. With both backends disabled,
EAL is not initialized. Saving and restoring the initializer's CPU affinity
prevents EAL's control-lcore pin from changing worker placement. DPDK network
workers register their existing native threads with EAL.

SPDK and DPDK are direct, independently pinned Git submodules. SPDK is configured
against the single DPDK installation selected by Bycorf; its nested DPDK is not
part of the build. Static linking retains network and storage driver
constructors without introducing another EAL instance. The MANA and mlx5
drivers can bring their own statically registered verbs providers. When the
independent RDMA backend is enabled, these drivers share the system verbs
implementation with librdmacm so device enumeration uses one provider registry.

The native FreeBSD source subset is copied into `third_party/freebsd` with
upstream license notices, a revision, and file hashes. It is compiled with
private kernel headers and partially linked into an isolated symbol namespace.
Only the explicit `bycorf_bsd_*` bridge is exposed; kernel malloc, sockets, and
other ABI-incompatible symbols cannot interpose host libc. The build checks
import hashes and rejects unimplemented kernel dependencies. The header
overlay changes legacy kernel clock declarations to worker-local TLS snapshots.
The host port supplies allocation, locks, epochs, timers, nonblocking socket
bridges, and worker-driven task dispatch; it does not embed a BSD scheduler.
It targets AArch64 and x86-64 using private, target-specific headers. Per-CPU
access uses worker TLS and distinct UMA offsets, including SMR reader state;
native kernel register and physical-map assumptions do not cross the host ABI.
Each owner keeps a bounded cache of primary mbuf storage between destructor
and constructor calls. Cached storage counts toward the shared zone limit.
At capacity another owner can claim idle storage without waiting for the
caching worker to run.

The prototype's kernel registries, VNETs, and EAL have process lifetime. It
supports one runtime per process. Network I/O and descriptors stop on worker
shutdown, but the complete BSD kernel subsystem teardown is not implemented.

Sources: `include/bycorf/io/backend_options.h`, `src/io/backend_options.cpp`,
`include/bycorf/io/net_backend.h`, `include/bycorf/io/storage_backend.h`, `src/io/io_uring_backend.cpp`,
`src/io/storage.cpp`, `src/io/spdk_storage.cpp`, `src/io/dpdk_environment.cpp`,
`cmake/Dpdk.cmake`, `cmake/Freebsd.cmake`, `cmake/build_freebsd.py`.
