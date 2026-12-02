// Stage 4: the feed handler program. Tracker decisions 1, 17, 21, 22 and 31; stage 6 adds --udp.
//
// Contract (tests/stage4_pipeline.sh and tests/stage6_udp.sh check it):
//
//   itchfh <file.itch>          replay a recorded file
//   itchfh -                    replay from stdin, e.g. gunzip -c day.gz | itchfh -
//   itchfh --udp <ip> <port>    receive the feed over UDP (stage 6)
//
//   The books are maintained on one thread. Best-bid-and-offer changes reach a second
//   thread, a stand-in for a strategy, through your SpscQueue from include/spsc.hpp.
//
//   The output must include, anywhere and in any order:
//     a line starting "messages <N>"       N = the number of messages processed
//     "<K> unknown order refs"            K = Books::unknown_refs
//     "final consumer state matches books" if, at the end, the second thread's view of every
//                                          stock's best bid and offer equals the books; or
//                                          "MISMATCH" if not
//   Exit with status 0 only if the views match (and, over UDP, the session completed).
//   Lines containing "wall time", "throughput", "latency" or "timer" are ignored when
//   output is compared, so print timings on such lines. Everything else must be
//   deterministic for a given input.
#include <cstdio>

int main(int argc, char** argv) {
    std::fprintf(stderr, "itchfh: not built yet (stage 4)\n");  // TODO
    return 1;
}
