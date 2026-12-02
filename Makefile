# Rebuild workspace. Each stage builds what it needs and runs its test.
CXX      ?= g++
CXXFLAGS ?= -std=c++20 -O2 -g -Wall -Wextra -Wno-unused-parameter -Iinclude -Isrc -pthread
TESTFLAGS = $(CXXFLAGS) -Itests
HDRS     := $(wildcard include/*.hpp src/*.hpp tests/*.hpp)
# Older ThreadSanitizer runtimes abort under high-entropy address randomization.
NOASLR   := $(shell setarch $$(uname -m) -R true 2>/dev/null && echo "setarch $$(uname -m) -R")

stage1: build/stage1
	./build/stage1
stage2: build/stage2
	./build/stage2
stage3: build/stage3 build/stage3_tsan
	./build/stage3
	$(NOASLR) ./build/stage3_tsan
stage4: build/itchfh build/stage2
	./tests/stage4_pipeline.sh
stage6: build/itchfh build/moldsend build/stage2
	./tests/stage6_udp.sh
stage7: build/stage7
	./build/stage7

# Wall-clock throughput of your build, and of main's built the same way.
bench: build/itchfh
	./scripts/bench.sh ./build/itchfh
bench-reference:
	./scripts/bench.sh reference

build/stage1: tests/stage1_decoder.cpp $(HDRS) | build
	$(CXX) $(TESTFLAGS) $< -o $@
build/stage2: tests/stage2_books.cpp $(HDRS) | build
	$(CXX) $(TESTFLAGS) $< -o $@
build/stage3: tests/stage3_spsc.cpp $(HDRS) | build
	$(CXX) $(TESTFLAGS) $< -o $@
build/stage3_tsan: tests/stage3_spsc.cpp $(HDRS) | build
	$(CXX) $(TESTFLAGS) -O1 -fsanitize=thread $< -o $@
build/stage7: tests/stage7_queue_audit.cpp $(HDRS) | build
	$(CXX) $(TESTFLAGS) $< -o $@
build/itchfh: src/main.cpp $(HDRS) | build
	$(CXX) $(CXXFLAGS) -O3 -march=native $< -o $@
build/moldsend: tools/moldsend.cpp $(HDRS) | build
	$(CXX) $(CXXFLAGS) $< -o $@
build:
	mkdir -p build

clean:
	rm -rf build

.PHONY: stage1 stage2 stage3 stage4 stage6 stage7 bench bench-reference clean
