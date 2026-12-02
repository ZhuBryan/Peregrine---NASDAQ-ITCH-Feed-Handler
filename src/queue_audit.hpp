// Stage 7: auditing price-time priority. Tracker decisions 37-38.
//
// Rebuild every price level as a queue of individual orders and check each execution
// against it, among the displayed orders the feed shows.
//
// Contract (tests/stage7_queue_audit.cpp checks it):
//
//   QueueAudit::priority_by_reference
//     false: the oldest order at a price is the one whose Add message arrived first
//     true:  the oldest order at a price is the one with the lowest reference number
//   on_message(m)      apply one message (any type; see include/itch.hpp)
//   stats()            the counts below, so far
//   live_orders()      orders currently live
//
//   Stats
//     executions             'E' and 'C' messages that name a live order
//     head_of_queue          ...where the order was at the best displayed price on its side
//                            and was the oldest order at that price
//     not_best_price         ...where a better-priced order was resting on the same side
//     not_oldest             ...at the best price, but an older order was waiting there
//     adds                   orders added ('A', 'F', and the new order of a 'U')
//     adds_out_of_sequence   with priority_by_reference: adds whose reference is lower than
//                            that of an order still resting at the same price (else 0)
//
// A replace ('U') is a new order: it joins the back of its new price's queue.
#pragma once
#include <cstddef>
#include <cstdint>

#include "book.hpp"
#include "itch.hpp"

class QueueAudit {
public:
    struct Stats {
        uint64_t executions = 0, head_of_queue = 0, not_best_price = 0, not_oldest = 0;
        uint64_t adds = 0, adds_out_of_sequence = 0;
    };

    bool priority_by_reference = false;

    void on_message(const uint8_t* m) {}           // TODO
    const Stats& stats() const { return stats_; }  // TODO: keep it up to date
    size_t live_orders() const { return 0; }       // TODO

private:
    Stats stats_;
};
