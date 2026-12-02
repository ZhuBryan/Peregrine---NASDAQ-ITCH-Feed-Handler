// Shared test helpers: a CHECK macro, encoders for ITCH messages, a brute-force order
// book, and a random message generator. Nothing here is part of what you are building.
#pragma once
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iterator>
#include <map>
#include <random>
#include <vector>

#define CHECK(c)                                                              \
    do {                                                                      \
        if (!(c)) {                                                           \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #c); \
            std::exit(1);                                                     \
        }                                                                     \
    } while (0)

namespace t {

using Buf = std::vector<uint8_t>;

// Appends `v` as a big-endian integer of `bytes` bytes.
inline void put(Buf& b, uint64_t v, int bytes) {
    for (int i = bytes - 1; i >= 0; --i) b.push_back(uint8_t(v >> (8 * i)));
}
inline void put_text(Buf& b, const char* s, size_t width) {  // space-padded, as ITCH sends text
    const size_t n = std::strlen(s);
    for (size_t i = 0; i < width; ++i) b.push_back(uint8_t(i < n ? s[i] : ' '));
}
// File framing (2-byte length) plus the 11-byte header every message starts with.
inline void header(Buf& b, size_t len, char type, uint16_t loc, uint64_t ts) {
    put(b, len, 2);
    b.push_back(uint8_t(type));
    put(b, loc, 2);
    put(b, 0, 2);  // tracking number
    put(b, ts, 6);
}

inline void add(Buf& b, uint16_t loc, uint64_t ts, uint64_t ref, char side, uint32_t sh, uint32_t px) {
    header(b, 36, 'A', loc, ts);
    put(b, ref, 8);
    b.push_back(uint8_t(side));
    put(b, sh, 4);
    put_text(b, "TEST", 8);
    put(b, px, 4);
}
inline void add_mpid(Buf& b, uint16_t loc, uint64_t ts, uint64_t ref, char side, uint32_t sh, uint32_t px) {
    header(b, 40, 'F', loc, ts);
    put(b, ref, 8);
    b.push_back(uint8_t(side));
    put(b, sh, 4);
    put_text(b, "TEST", 8);
    put(b, px, 4);
    put_text(b, "MPID", 4);
}
inline void exec(Buf& b, uint16_t loc, uint64_t ts, uint64_t ref, uint32_t sh) {
    header(b, 31, 'E', loc, ts);
    put(b, ref, 8);
    put(b, sh, 4);
    put(b, 0, 8);  // match number
}
inline void exec_priced(Buf& b, uint16_t loc, uint64_t ts, uint64_t ref, uint32_t sh, char printable, uint32_t px) {
    header(b, 36, 'C', loc, ts);
    put(b, ref, 8);
    put(b, sh, 4);
    put(b, 0, 8);  // match number
    b.push_back(uint8_t(printable));
    put(b, px, 4);
}
inline void cancel(Buf& b, uint16_t loc, uint64_t ts, uint64_t ref, uint32_t sh) {
    header(b, 23, 'X', loc, ts);
    put(b, ref, 8);
    put(b, sh, 4);
}
inline void del(Buf& b, uint16_t loc, uint64_t ts, uint64_t ref) {
    header(b, 19, 'D', loc, ts);
    put(b, ref, 8);
}
inline void replace(Buf& b, uint16_t loc, uint64_t ts, uint64_t old_ref, uint64_t new_ref, uint32_t sh, uint32_t px) {
    header(b, 35, 'U', loc, ts);
    put(b, old_ref, 8);
    put(b, new_ref, 8);
    put(b, sh, 4);
    put(b, px, 4);
}
inline void directory(Buf& b, uint16_t loc, uint64_t ts, const char* symbol) {  // 'R': only the symbol is filled in
    header(b, 39, 'R', loc, ts);
    put_text(b, symbol, 8);
    for (int i = 0; i < 20; ++i) b.push_back(0);
}
inline void status(Buf& b, uint16_t loc, uint64_t ts, char state) {  // 'H': 'T' trading, 'H' halted, ...
    header(b, 25, 'H', loc, ts);
    put_text(b, "TEST", 8);
    b.push_back(uint8_t(state));
    b.push_back(' ');
    put_text(b, "", 4);
}
inline void system_event(Buf& b, uint64_t ts, char code) {  // 'S': not about any order
    header(b, 12, 'S', 0, ts);
    b.push_back(uint8_t(code));
}

// Brute force: keeps every live order and finds the best prices by scanning all of them.
struct RefTop {
    uint32_t bid_px = 0, ask_px = 0;  // 0 = that side is empty
    uint64_t bid_qty = 0, ask_qty = 0;
};
struct RefBook {
    struct Order {
        uint16_t loc;
        char side;
        uint32_t px, qty;
    };
    std::map<uint64_t, Order> live;
    RefTop top(uint16_t loc) const {
        RefTop t;
        for (const auto& [ref, o] : live) {
            if (o.loc != loc) continue;
            if (o.side == 'B') {
                if (o.px > t.bid_px) t.bid_px = o.px, t.bid_qty = 0;
                if (o.px == t.bid_px) t.bid_qty += o.qty;
            } else {
                if (!t.ask_px || o.px < t.ask_px) t.ask_px = o.px, t.ask_qty = 0;
                if (o.px == t.ask_px) t.ask_qty += o.qty;
            }
        }
        return t;
    }
};

// Generates a random but valid stream: adds, executions, partial cancels, deletes and
// replaces, in a narrow band of prices so levels are shared, emptied and re-created
// constantly. Keeps a RefBook in step with what it generates.
struct Generator {
    std::mt19937 rng;
    uint16_t stocks;
    RefBook ref;
    uint64_t next_ref = 1, ts = 0;

    Generator(unsigned seed, uint16_t stocks_) : rng(seed), stocks(stocks_) {}
    uint32_t rnd(uint32_t n) { return uint32_t(rng() % n); }
    uint32_t price(char side) { return side == 'B' ? 99'900 + 10 * rnd(10) : 100'000 + 10 * rnd(10); }

    // Appends one message to b and returns the locate it is about.
    uint16_t next(Buf& b) {
        ts += 1000;
        const uint32_t op = rnd(100);
        auto pick = [&] {
            auto it = ref.live.begin();
            std::advance(it, rnd(uint32_t(ref.live.size())));
            return it;
        };
        if (ref.live.empty() || op < 45) {
            const uint16_t loc = uint16_t(1 + rnd(stocks));
            const char side = rnd(2) ? 'B' : 'S';
            const uint32_t px = price(side), qty = 1 + rnd(500);
            if (rnd(10) == 0)
                add_mpid(b, loc, ts, next_ref, side, qty, px);
            else
                add(b, loc, ts, next_ref, side, qty, px);
            ref.live[next_ref++] = {loc, side, px, qty};
            return loc;
        }
        auto it = pick();
        const uint16_t loc = it->second.loc;
        if (op < 70) {  // execution or partial cancel
            const uint32_t qty = 1 + rnd(it->second.qty);
            if (op < 52)
                exec(b, loc, ts, it->first, qty);
            else if (op < 58)
                exec_priced(b, loc, ts, it->first, qty, 'Y', it->second.px);
            else
                cancel(b, loc, ts, it->first, qty);
            if ((it->second.qty -= qty) == 0) ref.live.erase(it);
        } else if (op < 88) {
            del(b, loc, ts, it->first);
            ref.live.erase(it);
        } else {  // replace: same side, new reference, new price and size
            RefBook::Order o = it->second;
            o.px = price(o.side);
            o.qty = 1 + rnd(500);
            replace(b, loc, ts, it->first, next_ref, o.qty, o.px);
            ref.live.erase(it);
            ref.live[next_ref++] = o;
        }
        return loc;
    }
};

}  // namespace t
