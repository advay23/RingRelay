# RingRelay
A header-only C++20 library of SPSC and MPSC queues, with no mutexes in the queue code.

## Features
- Bounded (fixed array) and unbounded (linked list) storage, chosen by template policy
- Atomics with acquire-release ordering
- Cache-line alignment to limit false sharing

## Build and test
    cmake -B build -DCMAKE_BUILD_TYPE=Release
    cmake --build build
    ctest --test-dir build --output-on-failure
    ./build/bench

## Usage
    #include "ringrelay/queue.hpp"

    ringrelay::spsc_bounded<int, 1024> q;  // capacity must be a power of two
    q.try_emplace(42);                     // false if full
    auto v = q.try_pop();                  // std::optional<int>

Each queue allows one consumer. SPSC queues also allow only one producer.

## Progress guarantees
| Queue | Guarantee |
|---|---|
| spsc_bounded | Wait-free |
| mpsc_bounded | Not strictly lock-free: a stalled producer holds back the consumer |
| spsc_unbounded | Allocates, so depends on the allocator |
| mpsc_unbounded | Allocates; a stalled producer can also hide later items |

## Benchmarks
Middle value of three runs, `int` items, Release build on WSL.

| Queue | Producers | M items/s | Mutex baseline |
|---|---|---|---|
| spsc_bounded | 1 | 949.5 | 22.1 |
| mpsc_bounded | 4 | 27.6 | 11.8 |
| mpsc_unbounded | 4 | 22.0 | 11.8 |
| spsc_unbounded | 1 | 10.8 | 22.1 |

`spsc_unbounded` is slower than the mutex queue, likely due to per-item allocation.
Median round trip: 661 ns for `spsc_bounded`, 721 ns for the mutex queue.

See [benchmark_results.txt](benchmark_results.txt) for raw output and machine details.