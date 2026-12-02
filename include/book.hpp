// Stage 2: the order books for every stock on the feed. Tracker decisions 6-16.
//
// Contract (tests/stage2_books.cpp checks it):
//
//   Top                      best bid and offer of one stock: bid_px, ask_px (uint32_t,
//                            0 = that side is empty) and bid_qty, ask_qty (uint64_t, the total
//                            shares resting at that price).
//
//   Books(capacity_hint)     capacity_hint is a power of two, a guess at how many orders will
//                            be live at once. The books must still work when it is far too small.
//
//   add(locate, ref, side, shares, price)
//   reduce(locate, ref, shares)          execution or partial cancel; at most the order's size
//   remove(locate, ref)                  delete
//   replace(locate, old_ref, new_ref, shares, price)   same side, new reference, size and price
//     Each returns true if that stock's best bid or best offer changed, in price or in size.
//     A message naming an order that is not live changes nothing, returns false and adds one
//     to unknown_refs.
//
//   top(locate)              that stock's Top
//   live_orders()            how many orders are live, across all stocks
//
// Everything else, including how orders and price levels are stored, is yours to decide.
#pragma once
#include <cstddef>
#include <cstdint>

#include "itch.hpp"

struct Top {
    uint32_t bid_px = 0, ask_px = 0;
    uint64_t bid_qty = 0, ask_qty = 0;
};

class Books {
public:
    uint64_t unknown_refs = 0;

    explicit Books(size_t capacity_hint = 1 << 20) {}  // TODO

    bool add(uint16_t locate, uint64_t ref, char side, uint32_t shares, uint32_t price) { return false; }  // TODO
    bool reduce(uint16_t locate, uint64_t ref, uint32_t shares) { return false; }                          // TODO
    bool remove(uint16_t locate, uint64_t ref) { return false; }                                           // TODO
    bool replace(uint16_t locate, uint64_t old_ref, uint64_t new_ref, uint32_t shares, uint32_t price) {
        return false;  // TODO
    }

    Top top(uint16_t locate) const { return {}; }  // TODO
    size_t live_orders() const { return 0; }       // TODO
};
