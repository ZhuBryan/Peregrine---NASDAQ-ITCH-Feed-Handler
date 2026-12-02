# Peregrine rebuild

This branch is a workspace for rebuilding Peregrine from scratch. The implementation is
gone. What is left:

- **the interfaces** the tests need, in stub files with the contract written at the top
- **a test for each stage**, in `tests/`
- **two tools that are scaffolding**, not the system: `tools/moldsend.cpp` (replays a file
  over UDP and drops packets on purpose) and `scripts/get_data.sh` (downloads NASDAQ data)

`main` is the reference. Leave it alone until a stage is done.

- Crash course: https://claude.ai/artifact/VhapvEFpR16UcgbDMpk8Q8
- Decision tracker: https://claude.ai/artifact/G3mdnF5Lgaq7mX854Vnk3F

## How each stage goes

1. **Decide.** Open the stage's decisions in the tracker and answer them in chat with Claude,
   one at a time ("rebuild decision 6: ..."). Claude grades each one, says what you missed,
   and fills in the reference. Decide before you code: the point is to find out whether you
   would have made the same calls.
2. **Build.** Write the stage's files. The contract at the top of each stub says what the
   tests need; everything else is yours.
3. **Test.** Run `make stageN` until it prints `stage N passed`.
4. **Compare.** Only now look at the reference: `git diff main -- include/book.hpp`, or
   `git show main:include/book.hpp`. Ask Claude about any difference you cannot explain.

## Stages

| Stage | Decisions | You write | Run | Passes when |
|---|---|---|---|---|
| 1. Decoding | 2-5 | `include/itch.hpp` | `make stage1` | every message type decodes to the right fields; truncated and malformed messages are handled |
| 2. Order books | 6-16 | `include/book.hpp` | `make stage2` | after each of 100,000 random messages, every best bid and offer equals a brute-force book; 2M operations at scale |
| 3. Queue | 18-20 | `include/spsc.hpp` | `make stage3` | 2M items cross two threads in order and intact, clean under ThreadSanitizer |
| 4. Pipeline | 1, 17, 21-22, 31 | `src/main.cpp`, plus any headers | `make stage4` | the binary replays a stream from a file and from stdin, two threads, final view matches the books |
| 5. Performance | 23-30 | anything | `make bench`, `make bench-reference` | your call: the reference does about 8M messages a second on the laptop |
| 6. Network | 32-34 | `include/mold.hpp`, `src/main.cpp` | `make stage6` | with 2% of UDP packets dropped, output is identical to a file replay |
| 7. Queue audit | 37-38 | `src/queue_audit.hpp` | `make stage7` | scripted priority checks under both meanings of "oldest" |

Decisions 35-36 (correctness) run through every stage. Decision 39 (the imbalance study)
has no stage: build it into the consumer in stage 4 if you want it.

Stage 4 needs stages 1-3, stage 6 needs stage 4, and stage 7 needs stages 1 and 2.

## Data

Tests run on synthetic streams, so no data is needed to pass them. For real data:

```
./scripts/get_data.sh 300000000     # a 300 MB slice of 30 Dec 2019, enough for stage 4
./scripts/get_data.sh 2000000000    # the 2 GB slice the benchmarks use
```

`make stage4` also runs on `data/12302019.itch` when it is there.

## Rules of thumb

- Build on Linux or WSL with g++ 11 or newer.
- When a test fails, it prints the file and line of the check: read the check before
  changing code.
- When you change your mind about a decision, tell Claude, so the tracker stays true.
