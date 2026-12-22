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

# Bycorf

A C++ server framework built on stackless coroutines, with io_uring and
kernel-bypass support.

Bycorf targets Linux and C++23, with SPDK storage and a native FreeBSD/DPDK TCP
backend available alongside io_uring. Bycorf owns worker threads, scheduling,
connections, and asynchronous I/O; applications provide services above
`TcpStream`. RPC is available through a separate library target.

- [Name](#name)
- [Build and test](#build-and-test)
  - [DPDK networking and SPDK storage](#optional-dpdk-and-spdk-backends)
  - [Azure accelerated networking](#azure-accelerated-networking)
- [Optional RDMA connections and registration](#optional-rdma-connections-and-registration)
- [Run the examples](#run-the-examples)
- [Use Bycorf in a CMake project](#use-bycorf-in-a-cmake-project)
- [Development](#development)
- [Documentation](docs/README.md) and [roadmap](ROADMAP.md)

## Name

**Bycorf** (pronounced "bye-korf") combines kernel-**BY**pass,
**COR**outine, and **F**ramework, inspired by the description
"A kernel-bypass, coroutine-based server framework."

## Build and test

The default build uses Linux TCP and io_uring. It needs a C++23 compiler,
CMake 3.20 or newer, Ninja, Make, and OpenSSL development files. CI uses
Clang 18 and GCC 13 in Debug mode on Ubuntu 24.04, natively on AMD64 and
ARM64. Both compilers run the bounded-stack Task regression and the full
software regression suite.

### Ubuntu 24.04 prerequisites

Start with these packages for every build. The commands use GCC 13 on AMD64
and ARM64.

```bash
sudo apt-get update
sudo apt-get install --no-install-recommends \
  git ca-certificates build-essential gcc-13 g++-13 cmake ninja-build libssl-dev
```

Clone Bycorf for a standalone build.

```bash
git clone https://github.com/eloqdata/bycorf.git bycorf
cd bycorf
```

Run the remaining commands from the Bycorf repository root, including when
Bycorf is a submodule. All builds use the pinned Abseil and liburing sources.

```bash
git submodule update --init --depth 1 third_party/abseil third_party/liburing
```

For optional backends, continue with the extra packages and build commands
for [DPDK/SPDK](#optional-dpdk-and-spdk-backends),
[Azure network drivers](#azure-accelerated-networking)
or [RDMA connections](#optional-rdma-connections-and-registration).
The default build needs only the prerequisites above.

### Default TCP and io_uring build

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_C_COMPILER=gcc-13 -DCMAKE_CXX_COMPILER=g++-13
cmake --build build --parallel
ctest --test-dir build --output-on-failure --no-tests=error
```

Try the [TCP echo server](#tcp-echo) to verify a request and reply.
Use `-DCMAKE_BUILD_TYPE=Release` in a separate build directory for performance
measurements. A Debug build is the default development and CI workflow above.

`Task` uses direct symmetric coroutine transfers without an intermediate
runtime dispatcher. GCC builds enable `-foptimize-sibling-calls` through the
public CMake target, including at `-O0`, so immediate calls and returns do not
accumulate native stack. Other Debug optimization settings and assertions are
unchanged. Builds that include the headers without linking `bycorf::core` must
supply this GCC flag themselves. The Task regression checks the selected build
configuration with a 512 KiB native stack. Use Clang for AddressSanitizer builds;
GCC sanitizer instrumentation can inhibit tail transfers.

Runtime tests and examples need io_uring to be permitted by the host and
container policy, and enough locked-memory allowance for registered buffers.
If startup fails, check the host's `kernel.io_uring_disabled` setting and the
shell's `ulimit -l`; compilation alone does not verify these runtime conditions.

Software regressions use GoogleTest and are built only with
`BYCORF_BUILD_TESTS=ON`. Test builds fetch the pinned GoogleTest v1.17.0
sources unless an embedding project already supplies its targets; library and
example-only builds do not need GoogleTest. CTest discovers each case separately
with a `bycorf_` prefix, preserving per-case failures, timeouts, labels, and JUnit
results.

| Test suite | Coverage |
|---|---|
| `InlineRingQueue`, `ReceivedBufferQueue` | Queue types and inline capacities, moves, FIFO order, wrapping, growth, and shrinking |
| `CrossCoreDrain`, `CrossCoreDrainState` | Shared sender quotas across message kinds, overflow fairness, bitmap wrapping, and concurrent publication without lost work |
| `WorkerWait` | Publication between idle rechecks and blocking, MSG_RING/eventfd wakes, stop races, and runnable work preventing sleep |
| `WorkerScheduler` | Foreground/background FIFO admission, deferred turns, and reentrant local/remote work across queue relocation |
| `TaskTransfer` | Bounded native stack for sequential and nested awaits, asynchronous completion, cancellation ownership and reentrant callbacks |
| `RuntimeStartup`, `TcpServiceStop`, `Timer`, `Connect` | Early shutdown, timers and cancellation, loopback TCP, refused connections, deadlines, address validation, and retirement of losing deadlines |
| `ConnectionStorage` | Connection table growth and storage lifetime while suspended coroutines still borrow it |
| `TcpBufferedRead` | Bounded reads across queued receive buffers, partial buffers, unchanged ordinary reads, waiting, errors, EOF, and close without shrinking |
| `IoUringBackpressure` | Full submission queues, deferred sends and storage reads, queued cancellation, descriptor reuse, peer wakes, and shutdown |
| `BackendSelectionDeathTest` | Unsupported backend requests, inactive optional backends, and immutable allocator/backend selection |

Queue, backend-selection, and Task cases have 30-second timeouts; worker/I/O
cases have 90-second timeouts. Task cases run after re-exec with a 512 KiB native
stack. Backend-selection cases use subprocesses because allocator/backend
selection has process lifetime. Other cases own fresh worker/backend fixtures.
Listing tests does not initialize I/O or access devices.

List all cases, run one case through CTest, or filter the runtime binary directly:

```bash
ctest --test-dir build -N
ctest --test-dir build -R '^bycorf_Timer.CancelOnWorker$' --output-on-failure
./build/bycorf_runtime_tests --gtest_filter='Timer.*'
```

Network checks use one unpinned worker and ephemeral loopback ports or Unix
socket pairs. The connection-timeout probe warns if the host rejects its
unreachable destination immediately, since that exercises connection failure
instead of the deadline.
These software tests also run in a bypass-capable build with the default
kernel/io_uring selection, without activating EAL or accessing devices.

With `BYCORF_KERNEL_BYPASS=ON`, CTest also discovers the FreeBSD local-connect,
DPDK adaptive-mode, and SPDK backpressure suites. The DPDK and SPDK suites use
link-time device stubs; DPDK additionally uses an in-memory ring PMD. Their
cases run in subprocesses to isolate process-global backend initialization.
DPDK cases remain serial under CTest. The FreeBSD timeout is 15 seconds and
the DPDK/SPDK timeouts are 30 seconds.

The SPDK suite uses the real backend and Worker with stubs for EAL
initialization and NVMe device calls. It covers queue exhaustion, FIFO retries,
independent qpairs, large backlogs, submission/completion errors, completion-tag
reuse, and shutdown draining without NVMe hardware, hugepages, or device
binding. It still requires working io_uring and the normal runtime memlock
allowance. Run it alone with:

```bash
ctest --test-dir build-dpdk -R '^bycorf_SpdkBackpressureDeathTest\.' --output-on-failure
```

`bycorf_spdk_backpressure_check` is a separate read-only hardware check. It is
built in bypass test builds but excluded from CTest; running it requires
explicit SPDK device paths and a configured device allowlist.

To build tests without the example applications:

```bash
cmake -S . -B build -DBYCORF_BUILD_TESTS=ON -DBYCORF_BUILD_EXAMPLES=OFF
cmake --build build --parallel
ctest --test-dir build --output-on-failure --no-tests=error
```

### Optional DPDK and SPDK backends

After the [common prerequisites](#ubuntu-2404-prerequisites), install the
additional build tools and initialize DPDK, SPDK and its ISA-L dependencies.
The private FreeBSD stack uses Clang 18 even when GCC builds the application.
SPDK uses Bycorf's DPDK checkout.

```bash
sudo apt-get install --no-install-recommends \
  clang-18 meson pkg-config python3-pyelftools python3-dev python3-jinja2 python3-tabulate \
  autoconf automake libtool nasm help2man patch libnuma-dev uuid-dev \
  libaio-dev libjson-c-dev libncurses-dev libkeyutils-dev
git submodule update --init --depth 1 third_party/dpdk third_party/spdk
git -C third_party/spdk submodule update --init --depth 1 isa-l isa-l-crypto
```

For Azure, skip ahead to the [Azure build](#azure-accelerated-networking).
For the default TAP, ring and virtio drivers, build and test with these commands.

```bash
cmake -S . -B build-dpdk -G Ninja -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_C_COMPILER=gcc-13 -DCMAKE_CXX_COMPILER=g++-13 \
  -DBYCORF_KERNEL_BYPASS=ON
cmake --build build-dpdk --parallel
ctest --test-dir build-dpdk --output-on-failure --no-tests=error
```

`BYCORF_KERNEL_BYPASS` defaults to `OFF`. Enabling it builds DPDK networking
and SPDK storage together.
Applications select them independently with `ConfigureIoBackends` before
initialization. Kernel TCP and io_uring remain the startup defaults.

CMake exports the numeric `BYCORF_KERNEL_BYPASS` macro to linked consumers:
`1` when enabled and `0` otherwise. Use `#if BYCORF_KERNEL_BYPASS` for code
that requires the compiled DPDK/SPDK capabilities; use `DpdkNetworkEnabled()`
and `SpdkStorageEnabled()` to check the independent runtime selections.

Bypass builds link NUMA and UUID statically by default. The same policy covers
the MANA and mlx5 userspace providers when those drivers are built and the
independent RDMA backend is disabled. Set `BYCORF_DPDK_STATIC_DEPS=OFF` to
use the system linker defaults for these dependencies. These development
packages belong on the build host. Check the final executable with `ldd` for
the shared libraries its deployment host needs, including OpenSSL when
linked dynamically.

See the [DPDK/SPDK guide](docs/dpdk-prototype.md) for virtual-device tests,
device configuration and backend selection.

### Azure accelerated networking

Complete the [common prerequisites](#ubuntu-2404-prerequisites) and the
[DPDK/SPDK package and submodule setup](#optional-dpdk-and-spdk-backends)
first. Install the userspace development libraries before configuring CMake.
The following driver list adds NetVSC, MANA and mlx5 to the virtual drivers.
It does not require `BYCORF_ENABLE_RDMA`.

```bash
sudo apt-get install --no-install-recommends libibverbs-dev libnl-3-dev libnl-route-3-dev
cmake -S . -B build-azure -G Ninja -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_C_COMPILER=gcc-13 -DCMAKE_CXX_COMPILER=g++-13 \
  -DBYCORF_KERNEL_BYPASS=ON \
  -DBYCORF_DPDK_DRIVERS=net/tap,net/ring,net/virtio,bus/vmbus,net/netvsc,bus/auxiliary,common/mlx5,net/mlx5,net/mana
cmake --build build-azure --parallel
ctest --test-dir build-azure --output-on-failure --no-tests=error
```

Meson can skip drivers when build dependencies are missing. Check for all
five symbols in the unstripped example, one for each driver and each
verbs provider.

```bash
nm --defined-only build-azure/bycorf_backend_startup_check | \
  grep -E ' (net_netvsc_pmd_info|net_mana_pmd_info|mlx5_eth_pmd_info|verbs_provider_mana|verbs_provider_mlx5)$'
```

The software tests run without Azure hardware. On a VM, the accelerated
interface still needs matching kernel drivers and device access. Keep the
management interface on Linux TCP and follow the
[device setup guide](docs/dpdk-prototype.md#configuration) before starting DPDK.

## Optional RDMA connections and registration

`BYCORF_ENABLE_RDMA` enables the private worker facade, RC connection API and
explicit memory registration. It defaults to off and is independent of
`BYCORF_KERNEL_BYPASS`. For RDMA alone, start with the
[common prerequisites](#ubuntu-2404-prerequisites) and install the verbs and
RDMA connection manager development packages. When both backends are enabled,
DPDK shares the system libibverbs with librdmacm.

```bash
sudo apt-get install --no-install-recommends pkg-config libibverbs-dev librdmacm-dev
cmake -S . -B build-rdma -G Ninja -DCMAKE_BUILD_TYPE=Debug -DBYCORF_ENABLE_RDMA=ON
cmake --build build-rdma --parallel
ctest --test-dir build-rdma -R '^bycorf_(RdmaMemory|RcLoopFake)\.' --output-on-failure
```

The device-free `RdmaMemory` suite injects verbs failures and verifies lazy
initialization, cleanup order, range/permission checks, worker/context identity,
and retained registration lifetimes. The `RdmaRegistration` test skips unless
an explicit device is supplied. With an existing Soft-RoCE device (substitute
its name from `rdma link show`):

```bash
BYCORF_RDMA_TEST_DEVICE=rxe0 ctest --test-dir build-rdma \
  -R '^bycorf_RdmaRegistration\.' --output-on-failure
```

This opens the selected device, registers and deregisters memory, creates real
QPs sharing a PD, and checks permissions, bounds, and mismatched PD rejection.
It requires access to the device's uverbs node and sufficient memlock. For RC
connection tests on an existing Soft-RoCE interface, supply its local IP:

```bash
BYCORF_RDMA_TEST_IP=192.0.2.1 ctest --test-dir build-rdma \
  -R '^bycorf_RcLoop\.' --output-on-failure
```

These exercise idle-worker connection events, private data, distinct worker
contexts, shared CQ/PD ownership, bidirectional SEND/RECV, READ/WRITE data,
immediate-data messages and write notifications, refused connections and
close/accept races.
The device-free `RcLoopFake` cases additionally inject notification races,
provider capacity rounding, budget exhaustion, deadlines, CQ/device failures,
and late events during cancellation and shutdown. They also check per-direction
FIFO backpressure, descriptor snapshots, MR leases, post/flush failures,
frame-owned payload retirement, receive notification wakeups, mixed-opcode FIFO
ordering, remote range/permission failures and host-order immediate values. They use real
io_uring with link-time CM/verbs stubs. No device is opened by unused workers or
test discovery.

For a complete real-device run, including independent client/server examples,
use the [RDMA testing guide](docs/rdma-testing.md). Its integration runner fails
if any selected device test is skipped, and checks every supported RC data
opcode with 1-byte, 64-KiB and 1-MiB payloads:

```bash
python3 tests/rdma_integration.py --build-dir build-rdma --device rxe0 --ip 192.0.2.1
```

Use `Worker::OpenRdmaDevice(name)` or `AcquireRdmaDomain(owning_context)` on the
owner worker, then `RegisterRdmaMemory(domain, backing_span, explicit_access)`.
Keep the returned domain through QP destruction. `RegisteredMemory::Slice`
retains registration; `slice.Acquire(qp, local_access)` validates context/PD and
returns an SGE lease to retain through terminal completion. The caller owns
backing memory and must stop remote access before releasing registrations and
freeing it. See [RDMA ownership](docs/architecture/rdma.md) for remote descriptors,
permissions, CM context ownership, and the independent storage-buffer contract.

The RC API is in `bycorf/rdma/rc.h`. On the owning worker, call
`RcListener::Listen(worker, numeric_ip, port)` and await `listener.Accept()`, or
await `RcConnection::Connect(worker, numeric_ip, port)`. Pass `RcOptions` to set
QP/CQ capacities and the handshake timeout, and an optional byte span for CM
private data. Await `connection.Close()` or `listener.Close()` to join resource
retirement. Destruction only requests close. Use
`connection.protection_domain()` when registering memory for that connection.
An accepted connection stays on the listener's worker; moving a C++ handle
does not move worker ownership. Private data is limited to 56 bytes; CM may
report a padded peer-data length. The first connection fixes that worker/device
CQ capacity, and subsequent connections must request the same capacity.

Await `connection.Send(slice)` or `connection.Recv(slice)` for ordinary data
transfers. All data methods return `StatusOr<RcCompletion>` with `kind`, `bytes`
and optional `immediate`; receive reports the actual message length.
The lazy tasks copy their descriptors before returning and submit when
awaited. Register receive and RDMA READ destination memory with
`RdmaAccess::kLocalWrite`.
`SubmitSend/Recv(slice)` admit immediately and return an `RcOperation` with
`ready()`, `result()`, `Wait()` and `Cancel()`. Ordinary submission queues FIFO
on local SQ/RQ exhaustion and advances automatically on completion;
`TrySubmitSend/Recv` instead return `ResourceExhausted` without accepting work.
Provider posting errors are terminal, not automatically retried.

`Read(slice, remote)` and `Write(slice, remote)` transfer `slice.size()` bytes
starting at `RemoteMemoryRegion::address`, checked against its length.
`SendWithImm(slice, immediate)` sends a message with a host-order 32-bit value;
`WriteWithImm(slice, remote, immediate)` writes the remote region and delivers
a notification. Each has matching `Submit` and `TrySubmit` methods and shares
the connection's SQ FIFO with SEND. READ/WRITE do not consume peer receive WRs;
SEND and both immediate variants require an explicitly posted peer receive.

Receive results use `RcCompletionKind::kRecv` for SEND (with or without IMM),
and `kRecvWriteWithImm` for a remote write notification. In the latter case,
data lands in the remote region, the receive WR's buffer is untouched, and
`bytes` reports the remote write length. `immediate.has_value()` distinguishes
an absent value from a valid zero; values use host byte order in both directions.
Local SQ results use `kSend`, `kRead` or `kWrite` and carry no immediate value.
The peer must retain exported registrations and backing memory until the
protocol establishes remote quiescence. Await READ before submitting dependent
work; these primitives do not add implicit fences.

Each accepted operation retains its registration, including while queued, but
the caller must keep payload alive through its terminal result. Descriptors may
be changed or destroyed immediately after invocation. All SQ operations request a
completion; this permits local buffer reuse and does not imply peer application
consumption. Dropping an operation handle does not cancel it. Cancelling queued
work removes it independently; cancelling posted work closes the entire QP.
Join completion or `Close()` before destroying suspended callers or payload;
worker shutdown stops DMA and callbacks before reclaiming coroutine frames.
The application decides when to post receives and manages receive credits,
remote windows and business buffer pools. The worker directly polls CQs with a bounded budget, requests notifications
when preparing to sleep, then rechecks work before waiting on the shared ring.

## Run the examples

The default build enables `BYCORF_BUILD_EXAMPLES`. If it was disabled, set
`-DBYCORF_BUILD_EXAMPLES=ON` and rebuild before running these commands.

### TCP echo

Start the default single-worker server on `127.0.0.1:8080`.

```bash
./build/bycorf_echo
```

In a second Bash terminal, send a line and check that the server returns
`hello`.

```bash
exec 3<>/dev/tcp/127.0.0.1/8080
printf 'hello\n' >&3
read -r -t 5 reply <&3
printf '%s\n' "$reply"
exec 3>&-
```

The server accepts the bind address, port and worker count as optional
positional arguments. Stop it with Ctrl-C.
Workers pin to CPUs in the process's allowed affinity mask by default, so
choose a worker count no larger than the number of allowed CPUs.

### RDMA client/server

With `BYCORF_ENABLE_RDMA=ON`, run `bycorf_rdma_demo server <rdma-ip>` and
`bycorf_rdma_demo client <rdma-ip>` in separate terminals. Each side exits after
one checked exchange of all supported RC data operations. See the
[RDMA testing guide](docs/rdma-testing.md) for Soft-RoCE setup, payload sizes,
deadlines and the real-device integration runner.

### RPC echo and benchmark

Start the RPC server:

```bash
./build/rpc_echo_server 127.0.0.1 9000 1
```

In another terminal, run a five-second benchmark:

```bash
./build/rpc_bench 127.0.0.1 9000 1 1 1 64 5
```

The client arguments are server address, port, workers, connections per worker,
concurrent calls per connection, payload bytes, and duration in seconds.
It reports completed calls, throughput, and average latency; stop the server
with Ctrl-C afterwards. Use Release builds and separate CPU affinity sets
for server and client when measuring performance.

## Use Bycorf in a CMake project

Initialize Bycorf's Abseil and liburing submodules as above, then add its
checkout from the parent project's `CMakeLists.txt`:

```cmake
set(BYCORF_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
set(BYCORF_BUILD_TESTS OFF CACHE BOOL "" FORCE)
add_subdirectory(bycorf)

# After defining the application target:
target_link_libraries(my_server PRIVATE bycorf::core)
```

Link `bycorf::rpc` instead when using RPC; it also links the core runtime.
`bycorf::bycorf` and `bycorf::io` are aliases of `bycorf::core`.

For a companion executable that uses only kernel TCP and io_uring, link
`bycorf::kernel`. With bypass enabled this target builds a separate runtime
on demand, exports `BYCORF_KERNEL_BYPASS=0` and omits DPDK, SPDK and the
FreeBSD stack. With bypass disabled it aliases `bycorf::core`. Keep each
executable and its libraries on one runtime because the worker layouts differ.
The RDMA option applies independently to both targets.

Standalone builds default `BYCORF_BUILD_TESTS` to `BUILD_TESTING`. As a
subdirectory it defaults to off, leaving test registration to the parent.
Parents that want Bycorf's regressions should enable CTest at their own root
and set `BYCORF_BUILD_TESTS=ON` before adding the subdirectory.

Each connection allows one pending reader and one pending writer on its owning
worker. Cross-worker work must return to that owner before using the stream.
See the [architecture index](docs/architecture/README.md) for ownership,
shutdown, and backend contracts.

## Development

Bycorf uses Google-style C++23 formatting and pins clang-format 23.1.1 through
`pre-commit`. Install and enable the hook from the Bycorf repository root:

```bash
sudo apt-get install pre-commit
pre-commit install
```

The hook formats staged first-party C and C++ files. If it changes a file, the
commit stops so the result can be reviewed and staged before retrying. Format
the complete maintained source tree with:

```bash
pre-commit run clang-format --all-files
```

The CMake `format` and `format-check` targets are enabled only when the detected
system clang-format reports exactly version 23.1.1. The pre-commit environment
downloads that pinned formatter independently, so it does not add a runtime
dependency to Bycorf. Build outputs and local editor/agent configuration are
ignored; imported sources retain their upstream formatting and notices.

## Continuous integration

The [CI workflow](.github/workflows/ci.yml) runs on pull requests, pushes to
`main`, and manual dispatch. One job checks all maintained sources using the
pinned clang-format hook. Eight independent jobs build the core library, RPC
library, examples, and tests with GCC 13 and Clang 18 in Debug, then run CTest
natively with each compiler on AMD64 (`ubuntu-24.04`) and ARM64
(`ubuntu-24.04-arm`), with `BYCORF_KERNEL_BYPASS` both `OFF` and `ON`. The
workflow enables io_uring and raises the test shell's memlock limit on its
disposable runners.

CTest must discover at least one test. Its JUnit report and detailed logs are
uploaded as per-architecture/compiler/bypass artifacts retained for seven days.
The bypass jobs run the SPDK stub regression; DPDK/SPDK hardware testing
requires a separate host.

## License

EloqData-authored code and accompanying materials are Copyright (C) 2026
EloqData Inc. and licensed under the [Apache License, Version 2.0](LICENSE).
Third-party components retain their original copyright notices and licenses;
see [NOTICE](NOTICE) and the notices in those components.
