#pragma once
#include <cstddef>

namespace ringrelay {
struct single_producer {};
struct multi_producer {};

// Fixed array, no allocation after construction.
template <std::size_t Capacity>
struct bounded {
    static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0,
                  "Capacity must be a power of two, at least 2");
};

// Linked nodes, one allocation per push.
struct unbounded {};
}
