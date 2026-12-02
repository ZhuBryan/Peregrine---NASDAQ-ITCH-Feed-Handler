// Stage 2: the order books. Checks the contract at the top of include/book.hpp.
//   build/stage2                 run the tests
//   build/stage2 --emit PATH     write a synthetic ITCH stream for stages 4 and 6
#include <chrono>
#include <string>

#include "book.hpp"
#include "common.hpp"
#include "itch.hpp"

static bool same(const Top& a, const t::RefTop& b) {
    return a.bid_px == b.bid_px && a.ask_px == b.ask_px && a.bid_qty == b.bid_qty && a.ask_qty == b.ask_qty;
}

// Forwards decoded messages to the books and remembers what the last mutator returned.
struct Apply {
    Books& books;
    uint16_t loc = 0;
    bool changed = false;
    void directory(uint16_t, const char*) {}
    void add(uint16_t l, uint64_t, uint64_t ref, char side, uint32_t sh, uint32_t px) {
        loc = l, changed = books.add(l, ref, side, sh, px);
    }
    void reduce(uint16_t l, uint64_t, uint64_t ref, uint32_t sh) { loc = l, changed = books.reduce(l, ref, sh); }
    void remove(uint16_t l, uint64_t, uint64_t ref) { loc = l, changed = books.remove(l, ref); }
    void replace(uint16_t l, uint64_t, uint64_t old_ref, uint64_t new_ref, uint32_t sh, uint32_t px) {
        loc = l, changed = books.replace(l, old_ref, new_ref, sh, px);
    }
};

static void test_basics() {
    Books b;
    const Top empty = b.top(1);
    CHECK(empty.bid_px == 0 && empty.ask_px == 0 && empty.bid_qty == 0 && empty.ask_qty == 0);
    CHECK(b.add(1, 1, 'B', 100, 100000));  // first bid: best changes
    CHECK(!b.add(1, 2, 'B', 200, 99900));  // worse bid: best does not change
    CHECK(b.add(1, 4, 'S', 300, 100100));  // first offer
    CHECK(b.add(1, 5, 'B', 50, 100000));   // joins the best bid: its size changes
    Top top = b.top(1);
    CHECK(top.bid_px == 100000 && top.bid_qty == 150 && top.ask_px == 100100 && top.ask_qty == 300);
    CHECK(b.reduce(1, 1, 30));  // partial execution at the best bid
    CHECK(b.top(1).bid_qty == 120);
    CHECK(!b.reduce(1, 2, 200));              // fully executes the worse bid: best unchanged
    CHECK(b.remove(1, 1) && b.remove(1, 5));  // the last bids go: the bid side empties
    top = b.top(1);
    CHECK(top.bid_px == 0 && top.bid_qty == 0 && b.live_orders() == 1);
    CHECK(b.replace(1, 4, 6, 100, 100200));  // offer moves away
    CHECK(b.top(1).ask_px == 100200 && b.top(1).ask_qty == 100);
    CHECK(b.top(2).bid_px == 0 && b.top(2).ask_px == 0);  // stocks are independent
}

static void test_unknown_refs() {
    Books b;
    CHECK(b.unknown_refs == 0);
    CHECK(!b.reduce(1, 77, 10));
    CHECK(!b.remove(1, 77));
    CHECK(!b.replace(1, 77, 78, 10, 100000));
    CHECK(b.unknown_refs == 3);
    CHECK(b.live_orders() == 0);
}

// After every message of a random stream, every stock's best bid and offer must equal the
// brute-force answer, and the "changed" flag must be exact.
static void test_differential(unsigned seed, int n) {
    t::Generator gen(seed, 3);
    Books books(1 << 4);  // a tiny size hint: the books must cope with far more orders
    Apply apply{books};
    for (int i = 0; i < n; ++i) {
        t::Buf b;
        gen.next(b);
        Top before[4];
        for (uint16_t loc = 1; loc <= 3; ++loc) before[loc] = books.top(loc);
        itch::for_each_message(b.data(), b.size(), [&](const uint8_t* m) { itch::decode(m, apply); });
        for (uint16_t loc = 1; loc <= 3; ++loc) {
            if (!same(books.top(loc), gen.ref.top(loc)))
                std::fprintf(stderr, "seed %u, message %d: stock %u differs from the reference\n", seed, i, loc);
            CHECK(same(books.top(loc), gen.ref.top(loc)));
        }
        const Top after = books.top(apply.loc), was = before[apply.loc];
        const bool moved = after.bid_px != was.bid_px || after.bid_qty != was.bid_qty || after.ask_px != was.ask_px ||
                           after.ask_qty != was.ask_qty;
        CHECK(apply.changed == moved);
        CHECK(books.live_orders() == gen.ref.live.size());
    }
    CHECK(books.unknown_refs == 0);
}

// A million orders across a thousand stocks, then all of them deleted.
static void test_scale() {
    const auto t0 = std::chrono::steady_clock::now();
    Books books;
    const uint64_t n = 1'000'000;
    for (uint64_t ref = 1; ref <= n; ++ref)
        books.add(uint16_t(1 + ref % 1000), ref, ref % 2 ? 'B' : 'S', 100,
                  ref % 2 ? 99'000 + ref % 50 : 101'000 + ref % 50);
    CHECK(books.live_orders() == n);
    for (uint64_t ref = 1; ref <= n; ++ref) books.remove(uint16_t(1 + ref % 1000), ref);
    CHECK(books.live_orders() == 0 && books.unknown_refs == 0);
    for (uint16_t loc = 1; loc <= 1000; ++loc) CHECK(books.top(loc).bid_px == 0 && books.top(loc).ask_px == 0);
    const double ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
    std::printf("scale test: 2M operations in %.0f ms\n", ms);
}

static int emit(const char* path) {
    std::FILE* f = std::fopen(path, "wb");
    CHECK(f);
    t::Buf b;
    t::directory(b, 1, 0, "AAA");
    t::directory(b, 2, 0, "BBB");
    t::directory(b, 3, 0, "CCC");
    t::Generator gen(1, 3);
    for (int i = 0; i < 50'000; ++i) gen.next(b);
    CHECK(std::fwrite(b.data(), 1, b.size(), f) == b.size());
    std::fclose(f);
    return 0;
}

int main(int argc, char** argv) {
    if (argc == 3 && std::string(argv[1]) == "--emit") return emit(argv[2]);
    test_basics();
    test_unknown_refs();
    for (unsigned seed = 1; seed <= 5; ++seed) test_differential(seed, 20'000);
    test_scale();
    std::puts("stage 2 passed");
}
