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

#include "internal.h"
#include <sys/callout.h>
#include <sys/lock.h>

int hz = 1000;
int tick = 1000;
sbintime_t tick_sbt = SBT_1MS;
sbintime_t tc_tick_sbt = SBT_1MS;
_Thread_local volatile int ticks;
_Thread_local volatile time_t time_second;
_Thread_local volatile time_t time_uptime;
static uint64_t boot_ns;

// One non-cascading wheel per VNET owner. The first 256 slots are one
// millisecond wide. Each higher ring has 64 slots, eight times wider than
// the preceding ring. Even the largest positive sbintime fits the last
// ring. Slots index deadlines only: TCP may request zero tolerance.
enum {
  NEAR_SLOTS = 256,
  FAR_SLOTS = 64,
  LEVELS = 13,
  LEVEL_SHIFT = 9,
  LEVEL_MASK = 15 << LEVEL_SHIFT,
};
_Static_assert((SBT_MAX / SBT_1MS >> (3 * (LEVELS - 1))) < FAR_SLOTS,
               "timer wheel range");
_Static_assert((LEVELS - 1) << LEVEL_SHIFT <= LEVEL_MASK, "callout level bits");

static _Thread_local struct {
  uint64_t cursor;
  struct callout* first;
  unsigned active;
  uint64_t occupied[LEVELS][NEAR_SLOTS / 64];
  struct callout_tailq slots[NEAR_SLOTS + (LEVELS - 1) * FAR_SLOTS];
} wheel;

static uint64_t timer_tick(sbintime_t time) {
  return time > 0 ? (uint64_t)time / SBT_1MS : 0;
}

static struct callout_tailq* bucket(unsigned level, unsigned slot) {
  return &wheel.slots[level ? NEAR_SLOTS + (level - 1) * FAR_SLOTS + slot
                            : slot];
}

static unsigned timer_slot(unsigned level, uint64_t tick_number) {
  return (tick_number >> (3 * level)) &
         (level ? FAR_SLOTS - 1 : NEAR_SLOTS - 1);
}

static void insert_pending(struct callout* c) {
  // Advance the cursor only after draining due work. Even after a long
  // pause, no live ring can span two generations of the same slot.
  uint64_t when = MAX(timer_tick(c->c_time), wheel.cursor);
  unsigned level = 0;
  if (when - wheel.cursor >= NEAR_SLOTS) {
    level = 1;
    while ((when >> (3 * level)) - (wheel.cursor >> (3 * level)) >= FAR_SLOTS)
      ++level;
  }
  // This port owns c_iflags. Keep the level above FreeBSD's callout flags
  // so cancellation need not search rings as the deadline approaches.
  c->c_iflags |= CALLOUT_PENDING | (level << LEVEL_SHIFT);
  unsigned slot = timer_slot(level, when);
  struct callout_tailq* q = bucket(level, slot);
  if (TAILQ_EMPTY(q)) {
    TAILQ_INIT(q);
    wheel.occupied[level][slot / 64] |= 1ULL << (slot % 64);
    wheel.active |= 1U << level;
  }
  // Successive equal-delay TCP resets append in constant time. Only an
  // out-of-order deadline needs to search within its own slot.
  struct callout* last = TAILQ_LAST(q, callout_tailq);
  if (!last || last->c_time <= c->c_time) {
    TAILQ_INSERT_TAIL(q, c, c_links.tqe);
  } else {
    struct callout* at = TAILQ_FIRST(q);
    while (at->c_time <= c->c_time) at = TAILQ_NEXT(at, c_links.tqe);
    TAILQ_INSERT_BEFORE(at, c, c_links.tqe);
  }
  if (wheel.first && c->c_time < wheel.first->c_time) wheel.first = c;
}

static void remove_pending(struct callout* c) {
  unsigned level = (c->c_iflags & LEVEL_MASK) >> LEVEL_SHIFT;
  unsigned slot = timer_slot(level, MAX(timer_tick(c->c_time), wheel.cursor));
  struct callout_tailq* q = bucket(level, slot);
  TAILQ_REMOVE(q, c, c_links.tqe);
  c->c_iflags &= ~(CALLOUT_PENDING | LEVEL_MASK);
  // Cancellation can immediately free the enclosing socket. Defer finding
  // its successor until the next poll or sleep decision.
  if (wheel.first == c) wheel.first = NULL;
  if (TAILQ_EMPTY(q)) {
    uint64_t* bits = wheel.occupied[level];
    bits[slot / 64] &= ~(1ULL << (slot % 64));
    if (!bits[0] && (level || !(bits[1] | bits[2] | bits[3])))
      wheel.active &= ~(1U << level);
  }
}

static struct callout* first_pending(void) {
  if (wheel.first) return wheel.first;
  // Earlier insertions at the same absolute time can only be on the same
  // or a coarser ring. Visit coarse rings first to preserve FIFO ties.
  for (unsigned active = wheel.active; active;) {
    unsigned level = 31 - __builtin_clz(active);
    active &= ~(1U << level);
    unsigned start = timer_slot(level, wheel.cursor);
    unsigned word = start / 64;
    uint64_t* bits = wheel.occupied[level];
    uint64_t candidates = bits[word] & (~0ULL << (start % 64));
    while (!candidates) {
      word = level ? 0 : (word + 1) % (NEAR_SLOTS / 64);
      candidates = bits[word];
    }
    unsigned slot = word * 64 + __builtin_ctzll(candidates);
    struct callout* c = TAILQ_FIRST(bucket(level, slot));
    if (!wheel.first || c->c_time < wheel.first->c_time) wheel.first = c;
  }
  return wheel.first;
}

static sbintime_t ns_to_uptime(uint64_t ns) {
  return (ns / 1000000000) * SBT_1S + (ns % 1000000000) * SBT_1S / 1000000000;
}

static sbintime_t uptime_sbt(void) {
  return ns_to_uptime(bycorf_bsd_host.monotonic_ns() - boot_ns + 1000000000);
}

void bycorf_bsd_clock_update(void) {
  if (!boot_ns) boot_ns = bycorf_bsd_host.monotonic_ns();
  // Each VNET uses its owner's snapshot of the same process clock. Worker 0
  // may be asleep while another worker processes a retransmission timer.
  uint64_t ns = bycorf_bsd_host.monotonic_ns() - boot_ns + 1000000000;
  if (!wheel.active) wheel.cursor = timer_tick(ns_to_uptime(ns));
  ticks = ns / 1000000;
  time_uptime = ns / 1000000000;
  time_second = bycorf_bsd_host.realtime_ns() / 1000000000;
}

void getbinuptime(struct bintime* bt) {
  uint64_t ns = bycorf_bsd_host.monotonic_ns() - boot_ns + 1000000000;
  bt->sec = ns / 1000000000;
  bt->frac = (uint64_t)(((__uint128_t)(ns % 1000000000) << 64) / 1000000000);
}
void binuptime(struct bintime* bt) { getbinuptime(bt); }
void bintime(struct bintime* bt) {
  uint64_t ns = bycorf_bsd_host.realtime_ns();
  bt->sec = ns / 1000000000;
  bt->frac = (uint64_t)(((__uint128_t)(ns % 1000000000) << 64) / 1000000000);
}
void getboottimebin(struct bintime* bt) {
  uint64_t ns = bycorf_bsd_host.realtime_ns() -
                (bycorf_bsd_host.monotonic_ns() - boot_ns);
  bt->sec = ns / 1000000000;
  bt->frac = (uint64_t)(((__uint128_t)(ns % 1000000000) << 64) / 1000000000);
}
void getmicrouptime(struct timeval* tv) {
  struct bintime bt;
  getbinuptime(&bt);
  bintime2timeval(&bt, tv);
}
void microuptime(struct timeval* tv) { getmicrouptime(tv); }
void getmicrotime(struct timeval* tv) {
  struct bintime bt;
  bintime(&bt);
  bintime2timeval(&bt, tv);
}
void microtime(struct timeval* tv) { getmicrotime(tv); }
void nanouptime(struct timespec* ts) {
  struct bintime bt;
  getbinuptime(&bt);
  bintime2timespec(&bt, ts);
}
void nanotime(struct timespec* ts) {
  struct bintime bt;
  bintime(&bt);
  bintime2timespec(&bt, ts);
}

void callout_init(struct callout* c, int mpsafe) {
  (void)mpsafe;
  memset(c, 0, sizeof(*c));
  c->c_cpu = PCPU_GET(cpuid);
}
void _callout_init_lock(struct callout* c, struct lock_object* lock,
                        int flags) {
  callout_init(c, 1);
  c->c_lock = lock;
  c->c_flags = flags;
}
int _callout_stop_safe(struct callout* c, int flags) {
  (void)flags;
  if (c->c_cpu != PCPU_GET(cpuid))
    panic("cross-worker FreeBSD callout cancellation");
  if (!(c->c_iflags & CALLOUT_PENDING)) return 0;
  remove_pending(c);
  c->c_flags &= ~CALLOUT_ACTIVE;
  return 1;
}
void callout_when(sbintime_t sbt, sbintime_t precision, int flags,
                  sbintime_t* result, sbintime_t* prec) {
  *result = (flags & C_ABSOLUTE) ? sbt : uptime_sbt() + sbt;
  *prec = precision;
}
int callout_reset_sbt_on(struct callout* c, sbintime_t sbt,
                         sbintime_t precision, void (*function)(void*),
                         void* arg, int cpu, int flags) {
  // FreeBSD's non-RSS TCP default requests kernel CPU 0. In this port queue
  // steering already established the socket owner, and its timers must stay
  // with that VNET. Treat the kernel CPU argument as a placement hint; the
  // callout's actual owner is still checked by _callout_stop_safe below.
  (void)cpu;
  int replaced = _callout_stop_safe(c, 0);
  callout_when(sbt, precision, flags, &c->c_time, &c->c_precision);
  c->c_func = function;
  c->c_arg = arg;
  c->c_flags |= CALLOUT_ACTIVE;
  insert_pending(c);
  return replaced;
}
int callout_schedule(struct callout* c, int n) {
  return callout_reset_sbt_on(c, tick_sbt * n, 0, c->c_func, c->c_arg, -1,
                              C_HARDCLOCK);
}
void bycorf_bsd_callout_poll(void) {
  if (!wheel.active) return;
  const sbintime_t now = uptime_sbt();
  // Bound timer work so a burst of expirations cannot monopolize the worker.
  for (unsigned n = 0; n < 256; ++n) {
    struct callout* c = first_pending();
    if (!c || c->c_time > now) {
      wheel.cursor = timer_tick(now);
      break;
    }
    remove_pending(c);
    struct lock_object* lock = c->c_lock;
    const bool unlock = !(c->c_flags & CALLOUT_RETURNUNLOCKED);
    void (*fn)(void*) = c->c_func;
    void* arg = c->c_arg;
    bycorf_bsd_lock(lock);
    fn(arg);
    // The callback may have freed its enclosing object; do not read c again.
    if (unlock) bycorf_bsd_unlock(lock);
  }
}
uint64_t bycorf_bsd_deadline_ns(void) {
  if (bycorf_bsd_tasks_pending()) return bycorf_bsd_host.monotonic_ns();
  struct callout* c = first_pending();
  if (!c) return UINT64_MAX;
  sbintime_t now = uptime_sbt();
  if (c->c_time <= now) return bycorf_bsd_host.monotonic_ns();
  sbintime_t delta = c->c_time - now;
  return bycorf_bsd_host.monotonic_ns() +
         (uint64_t)(((__uint128_t)delta * 1000000000 + SBT_1S - 1) / SBT_1S);
}
