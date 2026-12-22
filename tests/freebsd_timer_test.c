// Copyright (C) 2026 EloqData Inc.
// SPDX-License-Identifier: Apache-2.0

// Link the same freestanding timers.o as the stack, with deterministic host
// clocks and a single worker. No kernel headers escape into the host runtime.
#include "internal.h"

// FreeBSD callout declarations depend on sbintime_t from internal.h.
#include <sys/callout.h>

static struct pcpu owner;
_Thread_local struct pcpu* bycorf_bsd_pcpu = &owner;
static uint64_t now = 1000000000;
static uint64_t read_clock(void) { return now; }
struct bycorf_bsd_host bycorf_bsd_host = {.monotonic_ns = read_clock,
                                          .realtime_ns = read_clock};
static bool tasks;
bool bycorf_bsd_tasks_pending(void) { return tasks; }
void bycorf_bsd_lock(struct lock_object* lock) { (void)lock; }
void bycorf_bsd_unlock(struct lock_object* lock) { (void)lock; }
void panic(const char* fmt, ...) { __builtin_trap(); }

#define CHECK(condition)               \
  do {                                 \
    if (!(condition)) return __LINE__; \
  } while (0)
static struct callout timers[513];
static unsigned fired, order[nitems(timers)];
static void record(void* arg) {
  struct callout* c = arg;
  if (callout_pending(c) || fired == nitems(order)) __builtin_trap();
  order[fired++] = c - timers;
}
static int arm(unsigned i, sbintime_t deadline) {
  return callout_reset_sbt(&timers[i], deadline, 0, record, &timers[i],
                           C_ABSOLUTE);
}

static void rearm(void* arg) {
  record(arg);
  callout_stop(&timers[1]);
  arm(0, 0);
}

int main(void) {
  bycorf_bsd_clock_update();
  for (unsigned i = 0; i < nitems(timers); ++i) callout_init(&timers[i], 1);
  CHECK(bycorf_bsd_deadline_ns() == UINT64_MAX);
  // Same deadline on three rings, plus two out-of-order sub-ms deadlines.
  arm(0, 3 * SBT_1S);
  arm(4, SBT_MAX);
  arm(5, SBT_MAX - 1);
  now = 2600000000;
  bycorf_bsd_callout_poll();
  arm(1, 3 * SBT_1S);
  now = 2900000000;
  bycorf_bsd_callout_poll();
  arm(2, 3 * SBT_1S);
  arm(3, 3 * SBT_1S - 1);
  CHECK(arm(3, 3 * SBT_1S - 2) == 1);
  CHECK(callout_stop(&timers[5]) && !callout_active(&timers[5]));
  CHECK(!callout_stop(&timers[5]));
  tasks = true;
  CHECK(bycorf_bsd_deadline_ns() == now);
  tasks = false;
  CHECK(bycorf_bsd_deadline_ns() == 3000000000);
  now = 2999999999;
  bycorf_bsd_callout_poll();
  CHECK(!fired);
  ++now;
  bycorf_bsd_callout_poll();
  CHECK(fired == 4 && order[0] == 3 && order[1] == 0 && order[2] == 1 &&
        order[3] == 2);
  CHECK(callout_stop(&timers[4]) && bycorf_bsd_deadline_ns() == UINT64_MAX);

  fired = 0;
  callout_reset_sbt(&timers[0], 0, 0, rearm, timers, C_ABSOLUTE);
  arm(1, 0);
  bycorf_bsd_callout_poll();
  CHECK(fired == 2 && order[0] == 0 && order[1] == 0);
  fired = 0;
  for (unsigned i = 0; i < nitems(timers); ++i) arm(i, 4 * SBT_1S);
  now += 1000000000000ULL;
  bycorf_bsd_callout_poll();
  CHECK(fired == 256 && bycorf_bsd_deadline_ns() == now);
  bycorf_bsd_callout_poll();
  CHECK(fired == 512 && bycorf_bsd_deadline_ns() == now);
  bycorf_bsd_callout_poll();
  CHECK(fired == nitems(timers) && bycorf_bsd_deadline_ns() == UINT64_MAX);
  for (unsigned i = 0; i < fired; ++i) CHECK(order[i] == i);

  // Compare against a linear minimum after resets, cancellations, circular
  // slot wraparound, and jumps over many complete revolutions.
  unsigned seed = 7, serial[nitems(timers)] = {0};
  for (unsigned step = 1; step <= 30000; ++step) {
    seed = seed * 1664525 + 1013904223;
    unsigned i = seed % nitems(timers);
    if (seed % 5 == 0) {
      CHECK(callout_stop(&timers[i]) == !!serial[i]);
      serial[i] = 0;
    } else {
      sbintime_t delay = ((sbintime_t)((seed >> 8) % 1000) << (seed % 32));
      CHECK(arm(i, sbinuptime() + delay) == !!serial[i]);
      serial[i] = step;
    }
    if (step % 37) continue;
    now += step % 407 ? 13000000 : 1100000000000ULL;
    fired = 0;
    bycorf_bsd_callout_poll();
    for (unsigned j = 0; j <= fired; ++j) {
      unsigned best = nitems(timers);
      for (unsigned k = 0; k < nitems(timers); ++k) {
        if (!serial[k]) continue;
        if (best == nitems(timers) || timers[k].c_time < timers[best].c_time ||
            (timers[k].c_time == timers[best].c_time &&
             serial[k] < serial[best]))
          best = k;
      }
      if (j == fired) {
        CHECK(best == nitems(timers) || timers[best].c_time > sbinuptime() ||
              fired == 256);
        break;
      }
      CHECK(best == order[j] && timers[best].c_time <= sbinuptime());
      serial[best] = 0;
    }
  }
  return 0;
}
