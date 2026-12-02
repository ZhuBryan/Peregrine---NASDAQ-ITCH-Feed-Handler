// Stage 3: the single-producer, single-consumer queue. Checks the contract at the top of
// include/spsc.hpp. `make stage3` also runs this under ThreadSanitizer.
#include <cstdint>
#include <thread>

#include "common.hpp"
#include "spsc.hpp"

// One thread: holds exactly its capacity, keeps order, and wraps around many times.
static void test_capacity() {
    SpscQueue<int> q(4);
    int v = 0;
    CHECK(!q.pop(v));
    for (int round = 0; round < 1000; ++round) {
        for (int i = 0; i < 4; ++i) CHECK(q.push(round * 4 + i));
        CHECK(!q.push(-1));  // full
        for (int i = 0; i < 4; ++i) CHECK(q.pop(v) && v == round * 4 + i);
        CHECK(!q.pop(v));  // empty
    }
    // Interleaved: never more than three in flight.
    for (int i = 0; i < 10000; ++i) {
        CHECK(q.push(i) && q.push(i + 1) && q.push(i + 2));
        CHECK(q.pop(v) && v == i && q.pop(v) && v == i + 1 && q.pop(v) && v == i + 2);
    }
}

// Two threads: every item arrives, once, in order, intact.
struct Event {
    uint64_t seq, check;
    uint32_t a, b;
    uint16_t c;
};

static void test_threads() {
    const uint64_t n = 2'000'000;
    SpscQueue<Event> q(1 << 10);  // small, so both the full and the empty paths are hit
    std::thread producer([&] {
        for (uint64_t i = 1; i <= n; ++i) {
            const Event e{i, i * 0x9E3779B97F4A7C15ull, uint32_t(i), uint32_t(~i), uint16_t(i * 7)};
            while (!q.push(e)) {
            }
        }
    });
    uint64_t expect = 1;
    Event e{};
    while (expect <= n) {
        if (!q.pop(e)) continue;
        CHECK(e.seq == expect);
        CHECK(e.check == expect * 0x9E3779B97F4A7C15ull && e.a == uint32_t(expect) && e.b == uint32_t(~expect) &&
              e.c == uint16_t(expect * 7));
        ++expect;
    }
    producer.join();
    CHECK(!q.pop(e));
}

int main() {
    test_capacity();
    test_threads();
    std::puts("stage 3 passed");
}
