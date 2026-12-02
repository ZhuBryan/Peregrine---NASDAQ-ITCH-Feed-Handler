// Stage 1: decoding NASDAQ TotalView-ITCH 5.0. Tracker decisions 2-5.
//
// Contract (tests/stage1_decoder.cpp checks it):
//
//   be16(p), be32(p), be48(p), be64(p)
//     Read a big-endian unsigned integer of 2, 4, 6 or 8 bytes starting at p. p may have
//     any alignment.
//
//   decode(m, handler)
//     m points at one message, starting with its type byte. Calls at most one of:
//       handler.directory(locate, const char* symbol)             'R'  symbol: 8 bytes, space-padded
//       handler.add(locate, ts, ref, side, shares, price)          'A', 'F'  side: 'B' or 'S'
//       handler.reduce(locate, ts, ref, shares)                    'E', 'C', 'X'
//       handler.remove(locate, ts, ref)                            'D'
//       handler.replace(locate, ts, old_ref, new_ref, shares, price)  'U'
//     and ignores every other type. Types: locate uint16_t, ts uint64_t (nanoseconds since
//     midnight), ref uint64_t, shares uint32_t, price uint32_t (1/10,000 of a dollar).
//
//   for_each_message(p, n, f, malformed = nullptr)
//     p[0..n) holds messages in NASDAQ's file framing: a 2-byte big-endian length, then that
//     many bytes of message. Calls f(m) for each complete message, in order, and returns the
//     number of bytes consumed. A message cut off by the end of the buffer is not consumed.
//     A message too short for its type is skipped and, if malformed is not null, counted in it.
//
// Every message begins: type (1 byte), stock locate (2), tracking number (2), timestamp (6).
// The other offsets are in NASDAQ's TotalView-ITCH 5.0 specification, on nasdaqtrader.com,
// and in tests/common.hpp, which builds each message this project reads.
#pragma once
#include <cstddef>
#include <cstdint>

namespace itch {

// Given: the regular trading session in ITCH time, and the number of stock locates.
inline constexpr uint64_t kRegularOpenNs = 34200ull * 1'000'000'000;   // 09:30
inline constexpr uint64_t kRegularCloseNs = 57600ull * 1'000'000'000;  // 16:00
inline constexpr size_t kLocates = 65536;

inline uint16_t be16(const uint8_t* p) {
    return 0;
}  // TODO
inline uint32_t be32(const uint8_t* p) {
    return 0;
}  // TODO
inline uint64_t be48(const uint8_t* p) {
    return 0;
}  // TODO
inline uint64_t be64(const uint8_t* p) {
    return 0;
}  // TODO

template <class Handler>
inline void decode(const uint8_t* m, Handler& h) {}  // TODO

template <class F>
inline size_t for_each_message(const uint8_t* p, size_t n, F&& f, uint64_t* malformed = nullptr) {
    return 0;  // TODO
}

}  // namespace itch
