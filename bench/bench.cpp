#include "ringrelay/queue.hpp"
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <thread>
#include <vector>

using Clock = std::chrono::steady_clock;
constexpr std::size_t kCap = 1024;

// Baseline: std::queue behind a mutex, with the same capacity limit.
struct MutexQueue {
    bool try_emplace(int v) {
        std::lock_guard lock(m);
        if (q.size() == kCap) return false;
        q.push(v);
        return true;
    }
    std::optional<int> try_pop() {
        std::lock_guard lock(m);
        if (q.empty()) return std::nullopt;
        int v = q.front();
        q.pop();
        return v;
    }
    std::mutex m;
    std::queue<int> q;
};

// Million items per second, one run.
template <class Q>
double run(int producers, int total) {
    auto q = std::make_unique<Q>();
    const int each = total / producers;
    const auto start = Clock::now();
    std::vector<std::thread> threads;
    for (int p = 0; p < producers; ++p)
        threads.emplace_back([&] {
            for (int i = 0; i < each; ++i)
                while (!q->try_emplace(i)) std::this_thread::yield();
        });
    for (int got = 0; got < each * producers;) {
        if (q->try_pop()) ++got;
        else std::this_thread::yield();
    }
    for (auto& t : threads) t.join();
    const std::chrono::duration<double> s = Clock::now() - start;
    return each * producers / s.count() / 1e6;
}

template <class Q>
void throughput(const char* name, int producers) {
    std::vector<double> r;
    for (int i = 0; i < 5; ++i) r.push_back(run<Q>(producers, 2'000'000));
    std::sort(r.begin(), r.end());
    std::printf("%-16s %d producer(s): %8.2f M items/s\n", name, producers, r[2]);
}

// Round trip: send a value, wait for the other thread to send it back.
template <class Q>
void latency(const char* name) {
    constexpr int n = 100'000;
    auto ping = std::make_unique<Q>();
    auto pong = std::make_unique<Q>();
    std::thread echo([&] {
        for (int i = 0; i < n; ++i) {
            std::optional<int> v;
            while (!(v = ping->try_pop())) std::this_thread::yield();
            while (!pong->try_emplace(*v)) std::this_thread::yield();
        }
    });
    std::vector<long long> ns;
    ns.reserve(n);
    for (int i = 0; i < n; ++i) {
        const auto start = Clock::now();
        while (!ping->try_emplace(i)) std::this_thread::yield();
        while (!pong->try_pop()) std::this_thread::yield();
        ns.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count());
    }
    echo.join();
    std::sort(ns.begin(), ns.end());
    std::printf("%-16s round trip: median %lld ns, p99 %lld ns\n", name, ns[n / 2], ns[n * 99 / 100]);
}

int main() {
    using namespace ringrelay;
    std::printf("Throughput (median of 5 runs)\n");
    throughput<MutexQueue>("mutex", 1);
    throughput<spsc_bounded<int, kCap>>("spsc_bounded", 1);
    throughput<spsc_unbounded<int>>("spsc_unbounded", 1);
    throughput<MutexQueue>("mutex", 4);
    throughput<mpsc_bounded<int, kCap>>("mpsc_bounded", 4);
    throughput<mpsc_unbounded<int>>("mpsc_unbounded", 4);
    std::printf("\nLatency\n");
    latency<MutexQueue>("mutex");
    latency<spsc_bounded<int, kCap>>("spsc_bounded");
}
