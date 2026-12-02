// Stage 3: the queue between the feed thread and the strategy thread. Tracker decisions 18-20.
//
// Contract (tests/stage3_spsc.cpp checks it, also under ThreadSanitizer):
//
//   SpscQueue<T>(capacity)   capacity is a power of two, at least 2; the queue holds exactly
//                            that many items
//   push(item)               producer thread only; false if the queue is full
//   pop(item)                consumer thread only; false if the queue is empty
//
// Exactly one thread pushes and exactly one thread pops. Items arrive once, in order.
#pragma once
#include <cstddef>

template <class T>
class SpscQueue {
public:
    explicit SpscQueue(size_t capacity) {}      // TODO
    bool push(const T& item) { return false; }  // TODO
    bool pop(T& item) { return false; }         // TODO
};
