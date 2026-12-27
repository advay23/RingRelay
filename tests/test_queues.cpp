#include "ringrelay/queue.hpp"
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <thread>
#include <vector>

#define CHECK(x) do { if (!(x)) { std::printf("FAILED line %d: %s\n", __LINE__, #x); std::abort(); } } while (0)

// Checks that nothing is lost or duplicated and each producer stays in order.
template <class Q>
void stress(int producers, int per_producer) {
    auto q = std::make_unique<Q>();
    std::vector<std::thread> threads;
    for (int p = 0; p < producers; ++p)
        threads.emplace_back([&, p] {
            for (int i = 0; i < per_producer; ++i)
                while (!q->try_emplace(p * per_producer + i)) std::this_thread::yield();
        });
    std::vector<int> next(producers, 0);
    for (int got = 0; got < producers * per_producer;) {
        if (auto v = q->try_pop()) {
            const int p = *v / per_producer;
            CHECK(*v % per_producer == next[p]);
            ++next[p];
            ++got;
        } else std::this_thread::yield();
    }
    for (auto& t : threads) t.join();
    CHECK(!q->try_pop());
}

int main() {
    ringrelay::spsc_bounded<int, 4> small;
    for (int i = 0; i < 4; ++i) CHECK(small.try_emplace(i));
    CHECK(!small.try_emplace(4));
    CHECK(*small.try_pop() == 0);

    stress<ringrelay::spsc_bounded<int, 1024>>(1, 200000);
    stress<ringrelay::spsc_unbounded<int>>(1, 200000);
    stress<ringrelay::mpsc_bounded<int, 1024>>(4, 50000);
    stress<ringrelay::mpsc_unbounded<int>>(4, 50000);
    std::puts("All tests passed");
}
