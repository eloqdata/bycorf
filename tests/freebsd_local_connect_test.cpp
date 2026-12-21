// Copyright (C) 2026 EloqData Inc.
// SPDX-License-Identifier: Apache-2.0

// Real BSD sockets and packet input, without DPDK, TAP, or kernel TCP.
#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <sys/random.h>
#include <sys/uio.h>
#include <time.h>

#include <array>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <utility>
#include <vector>

#include "../src/io/freebsd/abi.h"

namespace {
std::deque<std::vector<unsigned char>> packets;
unsigned wire_packets = 0;
unsigned mbuf_allocations = 0;
enum class Reject { kNone, kBeforeCopy, kAfterCopy };
Reject reject_next = Reject::kNone;
constexpr uint32_t kAddress = 0xc6130002;

void Check(bool ok, const char* what, int error = 0) {
  if (ok) return;
  std::fprintf(stderr, "FAIL %s: BSD errno %d\n", what, error);
  std::exit(1);
}
uint64_t Now(clockid_t clock) {
  timespec t{};
  Check(clock_gettime(clock, &t) == 0, "clock");
  return uint64_t(t.tv_sec) * 1000000000 + t.tv_nsec;
}
void Pump() {
  // Queueing, including to this same worker, prevents recursive TCP input
  // while the emitting socket still holds its PCB lock.
  unsigned budget = 4096;
  while (!packets.empty() && budget--) {
    auto frame = std::move(packets.front());
    packets.pop_front();
    bycorf_bsd_local_input(frame.data(), frame.size());
  }
  Check(packets.empty(), "bounded local packet progress");
  bycorf_bsd_poll();
}
void CheckGatheredSend(struct socket* source, struct socket* target) {
  // Accepted sockets use TCP_NODELAY. A sub-MSS framed reply should reach TCP
  // as one write even when an empty vector separates the header and payload.
  unsigned char header[] = "$4\r\n";
  unsigned char payload[] = {0, 1, 2, 255};
  unsigned char tail[] = "\r\n";
  const iovec vectors[] = {{header, 4}, {}, {payload, 4}, {tail, 2}};
  size_t sent = 1;
  Check(bycorf_bsd_sendv(source, vectors + 1, 1, &sent) == 0 && !sent,
        "empty vector");
  Check(packets.empty(), "idle before gathered send");
  Check(bycorf_bsd_sendv(source, vectors, std::size(vectors), &sent) == 0 &&
            sent == 10,
        "gathered send");
  Check(packets.size() == 1, "one packet for a short gathered reply");
  Check(vectors[0].iov_base == header && vectors[0].iov_len == 4 &&
            vectors[2].iov_base == payload && vectors[2].iov_len == 4 &&
            vectors[3].iov_base == tail && vectors[3].iov_len == 2,
        "caller retains the original vector cursors");
  Pump();
  unsigned char actual[10];
  size_t received = 0;
  Check(bycorf_bsd_receive(target, actual, sizeof(actual), &received) == 0 &&
            received == sizeof(actual) &&
            std::memcmp(actual, "$4\r\n\0\1\2\xff\r\n", sizeof(actual)) == 0,
        "binary gathered reply");
}

void CheckVectorProgress(struct socket* source, struct socket* target) {
  // Stall ACKs until TCP applies backpressure. Odd-sized slices make a short
  // completion likely to split a descriptor as well as the overall request.
  constexpr size_t kSlice = 8191, kCount = 129;
  std::vector<unsigned char> expected(kCount * kSlice), actual(expected.size());
  for (size_t i = 0; i < expected.size(); ++i) expected[i] = i * 37;
  size_t sent = 0, received = 0;
  bool blocked = false;
  const auto deadline = Now(CLOCK_MONOTONIC) + 5000000000;
  while (received < actual.size() && Now(CLOCK_MONOTONIC) < deadline) {
    size_t n = 0;
    if (sent < expected.size()) {
      std::array<iovec, kCount> vectors;
      size_t count = 0;
      for (size_t i = sent; i < expected.size();) {
        const size_t length = kSlice - i % kSlice;
        vectors[count++] = {expected.data() + i, length};
        i += length;
      }
      const int error = bycorf_bsd_sendv(source, vectors.data(), count, &n);
      Check((error == 0 && n > 0 && n <= expected.size() - sent) ||
                (error == 35 && !n),
            "vectored send progress", error);
      sent += n;
      if (!blocked && !error) continue;
      blocked = true;
    }
    Pump();
    const int error = bycorf_bsd_receive(target, actual.data() + received,
                                         actual.size() - received, &n);
    Check(error == 0 || error == 35, "vectored receive", error);
    received += n;
  }
  Check(blocked && sent == expected.size() && actual == expected &&
            received == actual.size(),
        "complete vectored payload after backpressure");
}

void Exchange(struct socket* source, struct socket* target) {
  std::array<unsigned char, 32769> expected{}, actual{};
  for (size_t i = 0; i < expected.size(); ++i) expected[i] = i * 37;
  size_t sent = 0, received = 0;
  const auto deadline = Now(CLOCK_MONOTONIC) + 5000000000;
  while (received < actual.size() && Now(CLOCK_MONOTONIC) < deadline) {
    size_t n = 0;
    if (sent < expected.size()) {
      const int error = bycorf_bsd_send(source, expected.data() + sent,
                                        expected.size() - sent, &n);
      Check(error == 0 || error == 35, "local send", error);
      sent += n;
    }
    Pump();
    const int error = bycorf_bsd_receive(target, actual.data() + received,
                                         actual.size() - received, &n);
    Check(error == 0 || error == 35, "local receive", error);
    received += n;
  }
  Check(sent == expected.size() && received == actual.size() &&
            actual == expected,
        "segmented binary local payload");
}

void CheckLocalConnect() {
  bycorf_bsd_host host{
      [](size_t n, size_t alignment) -> void* {
        // The pinned FreeBSD port aligns primary mbufs to MSIZE (256).
        if (n == 256 && alignment == 256) ++mbuf_allocations;
        void* p = nullptr;
        if (posix_memalign(&p, alignment, n)) return nullptr;
        std::memset(p, 0xa5, n);
        return p;
      },
      std::free,
      [] { return Now(CLOCK_MONOTONIC); },
      [] { return Now(CLOCK_REALTIME); },
      [](void* p, size_t n) {
        auto* bytes = static_cast<unsigned char*>(p);
        while (n) {
          auto used = getrandom(bytes, n, 0);
          if (used < 0 && errno == EINTR) continue;
          Check(used > 0, "random");
          bytes += used;
          n -= used;
        }
      },
      [](const char* p, size_t n) { std::fwrite(p, 1, n, stderr); },
      std::abort};
  Check(bycorf_bsd_initialize(&host, 1) == 0, "initialize");
  bycorf_bsd_interface interface{};
  interface.address = htonl(kAddress);
  interface.netmask = htonl(0xffffff00);
  interface.mac[0] = 2;
  interface.mac[5] = 2;
  interface.mtu = 1500;
  interface.transmit = [](void*, const bycorf_bsd_packet* packet) {
    const auto reject = std::exchange(reject_next, Reject::kNone);
    // A host allocation failure may reject the borrow without copying it.
    if (reject == Reject::kBeforeCopy) return 55;  // BSD ENOBUFS
    std::vector<unsigned char> frame(packet->length);
    packet->copy(packet->context, frame.data());
    // A full output queue rejects an already copied packet. Neither failure
    // may retain the BSD borrow; TCP must recover using its own send buffer.
    if (reject == Reject::kAfterCopy) return 55;
    const auto* bytes = frame.data();
    const uint32_t destination = htonl(kAddress);
    if (frame.size() >= 34 && bytes[12] == 8 && bytes[13] == 0 &&
        std::memcmp(bytes + 30, &destination, 4) == 0)
      packets.emplace_back(std::move(frame));
    else
      ++wire_packets;
    return 0;
  };
  Check(bycorf_bsd_attach_interface(&interface) == 0, "attach");
  struct socket *listener = nullptr, *client = nullptr, *accepted = nullptr;
  Check(bycorf_bsd_listen(interface.address, 16390, 16, &listener) == 0,
        "listen");
  const auto before = wire_packets;
  Check(bycorf_bsd_open_client(interface.address, 40000, &client) == 0,
        "open client");
  int error = bycorf_bsd_connect(client, interface.address, 16390);
  Check(error == 0 || error == 36, "connect same address/port", error);
  Check(packets.size() == 1, "local SYN queued");
  // The identical locally sourced SYN is invalid on the physical interface.
  // Keeping source validation there must not prevent trusted loopback input.
  bycorf_bsd_input(packets.front().data(), packets.front().size());
  Check(packets.size() == 1, "physical input rejects a spoofed local source");
  Check(bycorf_bsd_accept(listener, &accepted) == 35 && !accepted,
        "physical local-source packet does not create a connection");
  Pump();
  error = bycorf_bsd_connect_status(client);
  Check(error == 0, "local handshake", error);
  Check(bycorf_bsd_accept(listener, &accepted) == 0, "local accept");
  unsigned char probe;
  size_t received = 1;
  Check(
      bycorf_bsd_receive(accepted, &probe, 1, &received) == 35 && received == 0,
      "idle connected receive would block");
  Check(
      bycorf_bsd_receive(accepted, &probe, 0, &received) == 0 && received == 0,
      "empty read on an idle connection");
  CheckGatheredSend(accepted, client);
  const unsigned initial = mbuf_allocations;
  for (unsigned i = 0; i < 64; ++i) {
    Pump();
    CheckGatheredSend(accepted, client);
  }
  Check(mbuf_allocations - initial < 64,
        "reuse primary mbufs across short sends");
  CheckVectorProgress(accepted, client);
  Exchange(client, accepted);
  Exchange(accepted, client);
  reject_next = Reject::kBeforeCopy;
  Exchange(client, accepted);
  Check(reject_next == Reject::kNone, "allocation rejection exercised");
  reject_next = Reject::kAfterCopy;
  Exchange(accepted, client);
  Check(reject_next == Reject::kNone, "queue rejection exercised");
  Check(bycorf_bsd_close(accepted) == 0, "close accepted");
  Pump();
  unsigned char byte;
  size_t n = 1;
  Check(bycorf_bsd_receive(client, &byte, 1, &n) == 0 && n == 0, "local EOF");
  Check(bycorf_bsd_close(client) == 0, "close client");
  Pump();
  Check(bycorf_bsd_open_client(interface.address, 40001, &client) == 0,
        "open refused client");
  error = bycorf_bsd_connect(client, interface.address, 16391);
  Check(error == 0 || error == 36, "start refused connect", error);
  Pump();
  Check(bycorf_bsd_connect_status(client) == 61, "local ECONNREFUSED");
  Check(bycorf_bsd_close(client) == 0, "close refused client");
  Check(bycorf_bsd_close(listener) == 0, "close listener");
  Check(wire_packets == before, "local TCP never reaches physical output");
  std::puts(
      "PASS BSD local connect, binary duplex transfer, EOF, refusal and "
      "physical source validation");
}

TEST(FreeBsdLocalConnectDeathTest, DuplexTransferRejectionEofAndRefusal) {
  // The native stack cannot be reinitialized in-process. Its C callbacks use
  // fail-fast checks; the exit assertion reports those failures for this case.
  ASSERT_EXIT(
      {
        CheckLocalConnect();
        std::exit(0);
      },
      testing::ExitedWithCode(0), "");
}
}  // namespace
