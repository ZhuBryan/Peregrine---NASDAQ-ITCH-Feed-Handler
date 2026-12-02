// Stage 1: decoding and framing. Checks the contract at the top of include/itch.hpp.
#include <string>

#include "common.hpp"
#include "itch.hpp"

// Records every call decode() makes.
struct Calls {
    std::vector<std::string> log;
    void directory(uint16_t loc, const char* sym) {
        log.push_back("R " + std::to_string(loc) + " " + std::string(sym, 8));
    }
    void add(uint16_t loc, uint64_t ts, uint64_t ref, char side, uint32_t sh, uint32_t px) {
        log.push_back("add " + std::to_string(loc) + " " + std::to_string(ts) + " " + std::to_string(ref) + " " + side +
                      " " + std::to_string(sh) + " " + std::to_string(px));
    }
    void reduce(uint16_t loc, uint64_t ts, uint64_t ref, uint32_t sh) {
        log.push_back("reduce " + std::to_string(loc) + " " + std::to_string(ts) + " " + std::to_string(ref) + " " +
                      std::to_string(sh));
    }
    void remove(uint16_t loc, uint64_t ts, uint64_t ref) {
        log.push_back("remove " + std::to_string(loc) + " " + std::to_string(ts) + " " + std::to_string(ref));
    }
    void replace(uint16_t loc, uint64_t ts, uint64_t old_ref, uint64_t new_ref, uint32_t sh, uint32_t px) {
        log.push_back("replace " + std::to_string(loc) + " " + std::to_string(ts) + " " + std::to_string(old_ref) +
                      " " + std::to_string(new_ref) + " " + std::to_string(sh) + " " + std::to_string(px));
    }
};

static Calls decode_all(const t::Buf& b, uint64_t* malformed = nullptr) {
    Calls c;
    const size_t used =
        itch::for_each_message(b.data(), b.size(), [&](const uint8_t* m) { itch::decode(m, c); }, malformed);
    CHECK(used == b.size());
    return c;
}

static void test_big_endian() {
    const uint8_t bytes[8] = {0x01, 0x23, 0x45, 0x67, 0x89, 0xAB, 0xCD, 0xEF};
    CHECK(itch::be16(bytes) == 0x0123);
    CHECK(itch::be32(bytes) == 0x01234567u);
    CHECK(itch::be48(bytes) == 0x0123456789ABull);
    CHECK(itch::be64(bytes) == 0x0123456789ABCDEFull);
    CHECK(itch::be32(bytes + 1) == 0x23456789u);  // fields are not aligned in a message
}

static void test_each_type() {
    const uint64_t ts = 0x123456789ABCull, ref = 0x1122334455667788ull;
    struct Case {
        t::Buf b;
        std::string want;
    };
    std::vector<Case> cases(9);
    t::add(cases[0].b, 7, ts, ref, 'S', 300, 1234500);
    cases[0].want = "add 7 " + std::to_string(ts) + " " + std::to_string(ref) + " S 300 1234500";
    t::add_mpid(cases[1].b, 7, ts, ref, 'B', 250, 999900);
    cases[1].want = "add 7 " + std::to_string(ts) + " " + std::to_string(ref) + " B 250 999900";
    t::exec(cases[2].b, 7, ts, ref, 40);
    cases[2].want = "reduce 7 " + std::to_string(ts) + " " + std::to_string(ref) + " 40";
    t::exec_priced(cases[3].b, 7, ts, ref, 41, 'Y', 1234600);
    cases[3].want = "reduce 7 " + std::to_string(ts) + " " + std::to_string(ref) + " 41";
    t::cancel(cases[4].b, 7, ts, ref, 42);
    cases[4].want = "reduce 7 " + std::to_string(ts) + " " + std::to_string(ref) + " 42";
    t::del(cases[5].b, 7, ts, ref);
    cases[5].want = "remove 7 " + std::to_string(ts) + " " + std::to_string(ref);
    t::replace(cases[6].b, 7, ts, ref, ref + 1, 500, 1234700);
    cases[6].want =
        "replace 7 " + std::to_string(ts) + " " + std::to_string(ref) + " " + std::to_string(ref + 1) + " 500 1234700";
    t::directory(cases[7].b, 9, ts, "AAPL");
    cases[7].want = "R 9 AAPL    ";
    // Types that do not touch the book must not reach the handler.
    t::status(cases[8].b, 7, ts, 'H');
    t::system_event(cases[8].b, ts, 'O');
    for (const Case& c : cases) {
        const Calls got = decode_all(c.b);
        if (c.want.empty()) {
            CHECK(got.log.empty());
        } else {
            CHECK(got.log.size() == 1);
            if (got.log[0] != c.want) std::fprintf(stderr, "want: %s\ngot:  %s\n", c.want.c_str(), got.log[0].c_str());
            CHECK(got.log[0] == c.want);
        }
    }
}

static void test_framing() {
    t::Buf b;
    t::add(b, 1, 1, 10, 'B', 100, 100000);
    t::exec(b, 1, 2, 10, 100);
    // Messages are handed over in order, and the return value is the bytes consumed.
    CHECK(decode_all(b).log.size() == 2);
    // A message cut off by the end of the buffer is left for later: none of it is consumed.
    for (size_t cut = 1; cut < 31 + 2; ++cut) {
        size_t calls = 0;
        const size_t used = itch::for_each_message(b.data(), b.size() - cut, [&](const uint8_t*) { ++calls; });
        CHECK(calls == 1 && used == 36 + 2);
    }
    CHECK(itch::for_each_message(b.data(), 1, [&](const uint8_t*) { CHECK(false); }) == 0);
    CHECK(itch::for_each_message(b.data(), 0, [&](const uint8_t*) { CHECK(false); }) == 0);
}

static void test_malformed() {
    t::Buf b;
    t::put(b, 0, 2);  // a zero-length message
    t::put(b, 5, 2);  // an 'E' with only 5 of its 31 bytes
    for (char c : {'E', 'x', 'x', 'x', 'x'}) b.push_back(uint8_t(c));
    t::header(b, 12, 'D', 1, 0);  // a 'D' cut off inside its order reference
    b.push_back(0);
    t::add(b, 1, 0, 42, 'B', 100, 10000);  // one good message after the bad ones
    uint64_t malformed = 0;
    const Calls c = decode_all(b, &malformed);
    CHECK(malformed == 3);
    CHECK(c.log.size() == 1 && c.log[0] == "add 1 0 42 B 100 10000");
    // The counter is optional.
    CHECK(decode_all(b).log.size() == 1);
}

int main() {
    test_big_endian();
    test_each_type();
    test_framing();
    test_malformed();
    std::puts("stage 1 passed");
}
