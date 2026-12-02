// Stage 7: the queue-priority audit. Checks the contract at the top of src/queue_audit.hpp.
#include "common.hpp"
#include "itch.hpp"
#include "queue_audit.hpp"

static void run(QueueAudit& audit, const t::Buf& b) {
    CHECK(itch::for_each_message(b.data(), b.size(), [&](const uint8_t* m) { audit.on_message(m); }) == b.size());
}

// One execution in turn, one that jumps an older order at the same price, and one below
// the best price.
static void test_scripted() {
    const uint64_t ts = itch::kRegularOpenNs + 60'000'000'000ull;  // 09:31
    t::Buf b;
    t::status(b, 1, ts - 5'000'000'000ull, 'T');
    t::add(b, 1, ts + 1, 1, 'B', 100, 100000);  // best bid, nothing ahead
    t::add(b, 1, ts + 2, 2, 'B', 100, 100000);  // queues behind order 1
    t::add(b, 1, ts + 3, 3, 'B', 100, 100100);  // improves the bid
    t::exec(b, 1, ts + 4, 3, 100);              // best price, front of its queue: in turn
    t::exec(b, 1, ts + 5, 2, 100);              // best price, but order 1 is older
    t::add(b, 1, ts + 6, 4, 'B', 100, 99900);   // behind the best price
    t::exec(b, 1, ts + 7, 4, 50);               // order 1 at 10.00 is better priced
    QueueAudit audit;
    run(audit, b);
    const auto& s = audit.stats();
    CHECK(s.executions == 3);
    CHECK(s.head_of_queue == 1);
    CHECK(s.not_oldest == 1);
    CHECK(s.not_best_price == 1);
    CHECK(audit.live_orders() == 2);  // order 1, and what is left of order 4
}

// The two meanings of "oldest": an order that reaches the feed after a higher-numbered one at
// the same price is behind it by arrival, and ahead of it by reference number.
static void test_two_models() {
    const uint64_t ts = itch::kRegularOpenNs + 60'000'000'000ull;
    t::Buf b;
    t::add(b, 1, ts + 1, 10, 'S', 100, 100000);
    t::add(b, 1, ts + 2, 5, 'S', 100, 100000);  // arrives second, numbered lower
    t::add(b, 1, ts + 3, 20, 'S', 100, 100000);
    t::exec(b, 1, ts + 4, 5, 100);
    for (bool by_reference : {false, true}) {
        QueueAudit audit;
        audit.priority_by_reference = by_reference;
        run(audit, b);
        const auto& s = audit.stats();
        CHECK(s.adds == 3);
        CHECK(s.adds_out_of_sequence == (by_reference ? 1u : 0u));  // counted when ranking by reference
        CHECK(s.executions == 1);
        CHECK(s.head_of_queue == (by_reference ? 1u : 0u));
        CHECK(s.not_oldest == (by_reference ? 0u : 1u));
        CHECK(audit.live_orders() == 2);
    }
}

// A replace is a new order: it goes to the back of its new level's queue.
static void test_replace_loses_priority() {
    const uint64_t ts = itch::kRegularOpenNs + 60'000'000'000ull;
    t::Buf b;
    t::add(b, 1, ts + 1, 1, 'B', 100, 100000);
    t::add(b, 1, ts + 2, 2, 'B', 100, 100000);
    t::replace(b, 1, ts + 3, 1, 3, 100, 100000);  // order 1 re-sent as order 3, same price
    t::exec(b, 1, ts + 4, 2, 100);                // order 2 is now first in line
    QueueAudit audit;
    audit.priority_by_reference = true;
    run(audit, b);
    CHECK(audit.stats().executions == 1 && audit.stats().head_of_queue == 1);
}

int main() {
    test_scripted();
    test_two_models();
    test_replace_loses_priority();
    std::puts("stage 7 passed");
}
