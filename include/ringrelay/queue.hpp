#pragma once
#include "cache_line.hpp"
#include "policies.hpp"
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

namespace ringrelay {

template <class T, class Producers, class Storage>
class queue;

// ---------- SPSC, bounded: wait-free ring buffer ----------
template <class T, std::size_t N>
class queue<T, single_producer, bounded<N>> {
    static_assert(std::is_nothrow_move_constructible_v<T>);
public:
    queue() = default;
    queue(const queue&) = delete;
    queue& operator=(const queue&) = delete;
    ~queue() { while (try_pop()) {} }

    // Producer only. Returns false if full.
    template <class... Args>
    bool try_emplace(Args&&... args) {
        const auto tail = tail_.load(std::memory_order_relaxed);
        if (tail - head_cache_ == N) {
            head_cache_ = head_.load(std::memory_order_acquire);
            if (tail - head_cache_ == N) return false;
        }
        std::construct_at(slot(tail), std::forward<Args>(args)...);
        tail_.store(tail + 1, std::memory_order_release);  // publish item
        return true;
    }

    // Consumer only.
    std::optional<T> try_pop() {
        const auto head = head_.load(std::memory_order_relaxed);
        if (head == tail_cache_) {
            tail_cache_ = tail_.load(std::memory_order_acquire);
            if (head == tail_cache_) return std::nullopt;
        }
        T* p = slot(head);
        std::optional<T> out(std::move(*p));
        std::destroy_at(p);
        head_.store(head + 1, std::memory_order_release);  // free slot
        return out;
    }

private:
    T* slot(std::size_t i) {
        return reinterpret_cast<T*>(data_ + (i & (N - 1)) * sizeof(T));
    }
    alignas(cache_line) std::atomic<std::size_t> head_{0};  // consumer writes
    std::size_t tail_cache_{0};                             // consumer only
    alignas(cache_line) std::atomic<std::size_t> tail_{0};  // producer writes
    std::size_t head_cache_{0};                             // producer only
    alignas(cache_line) alignas(T) std::byte data_[N * sizeof(T)];
};

// ---------- MPSC, bounded: per-slot sequence numbers ----------
template <class T, std::size_t N>
class queue<T, multi_producer, bounded<N>> {
    static_assert(std::is_nothrow_move_constructible_v<T>);
    struct alignas(cache_line) cell {
        std::atomic<std::size_t> seq;
        std::optional<T> value;
    };
public:
    queue() {
        for (std::size_t i = 0; i < N; ++i)
            cells_[i].seq.store(i, std::memory_order_relaxed);
    }
    queue(const queue&) = delete;
    queue& operator=(const queue&) = delete;

    // Any thread. Returns false if full.
    template <class... Args>
    bool try_emplace(Args&&... args) {
        static_assert(std::is_nothrow_constructible_v<T, Args&&...>,
                      "a throw after claiming a slot would stall the queue");
        auto pos = tail_.load(std::memory_order_relaxed);
        for (;;) {
            cell& c = cells_[pos & (N - 1)];
            const auto seq = c.seq.load(std::memory_order_acquire);
            const auto diff = static_cast<std::intptr_t>(seq - pos);
            if (diff == 0) {  // slot free: try to claim it
                if (tail_.compare_exchange_weak(pos, pos + 1,
                                                std::memory_order_relaxed)) {
                    c.value.emplace(std::forward<Args>(args)...);
                    c.seq.store(pos + 1, std::memory_order_release);
                    return true;
                }
            } else if (diff < 0) {
                return false;
            } else {
                pos = tail_.load(std::memory_order_relaxed);
            }
        }
    }

    // Consumer only.
    std::optional<T> try_pop() {
        cell& c = cells_[head_ & (N - 1)];
        if (c.seq.load(std::memory_order_acquire) != head_ + 1) return std::nullopt;
        std::optional<T> out(std::move(c.value));
        c.value.reset();
        c.seq.store(head_ + N, std::memory_order_release);
        ++head_;
        return out;
    }

private:
    std::array<cell, N> cells_;
    alignas(cache_line) std::atomic<std::size_t> tail_{0};
    alignas(cache_line) std::size_t head_{0};
};

namespace detail {
template <class T>
struct node {
    std::atomic<node*> next{nullptr};
    std::optional<T> value;
};
}

// ---------- SPSC, unbounded: linked list with a dummy node ----------
template <class T>
class queue<T, single_producer, unbounded> {
    static_assert(std::is_nothrow_move_constructible_v<T>);
    using node = detail::node<T>;
public:
    queue() : head_(new node), tail_(head_) {}
    queue(const queue&) = delete;
    queue& operator=(const queue&) = delete;
    ~queue() {
        while (head_) delete std::exchange(head_, head_->next.load());
    }

    template <class... Args>
    bool try_emplace(Args&&... args) {
        auto n = std::make_unique<node>();
        n->value.emplace(std::forward<Args>(args)...);
        node* raw = n.release();
        tail_->next.store(raw, std::memory_order_release);
        tail_ = raw;
        return true;
    }

    std::optional<T> try_pop() {
        node* next = head_->next.load(std::memory_order_acquire);
        if (!next) return std::nullopt;
        std::optional<T> out(std::move(next->value));
        next->value.reset();
        delete std::exchange(head_, next);
        return out;
    }

private:
    alignas(cache_line) node* head_;
    alignas(cache_line) node* tail_;
};

// ---------- MPSC, unbounded: Vyukov's intrusive-list design ----------
template <class T>
class queue<T, multi_producer, unbounded> {
    static_assert(std::is_nothrow_move_constructible_v<T>);
    using node = detail::node<T>;
public:
    queue() : head_(new node), tail_(head_) {}
    queue(const queue&) = delete;
    queue& operator=(const queue&) = delete;
    ~queue() {
        while (head_) delete std::exchange(head_, head_->next.load());
    }

    template <class... Args>
    bool try_emplace(Args&&... args) {
        auto n = std::make_unique<node>();
        n->value.emplace(std::forward<Args>(args)...);
        node* raw = n.release();
        node* prev = tail_.exchange(raw, std::memory_order_acq_rel);
        prev->next.store(raw, std::memory_order_release);
        return true;
    }

    // May briefly report empty while a producer is between the two steps above.
    std::optional<T> try_pop() {
        node* next = head_->next.load(std::memory_order_acquire);
        if (!next) return std::nullopt;
        std::optional<T> out(std::move(next->value));
        next->value.reset();
        delete std::exchange(head_, next);
        return out;
    }

private:
    alignas(cache_line) node* head_;
    alignas(cache_line) std::atomic<node*> tail_;
};

template <class T, std::size_t N> using spsc_bounded = queue<T, single_producer, bounded<N>>;
template <class T, std::size_t N> using mpsc_bounded = queue<T, multi_producer, bounded<N>>;
template <class T> using spsc_unbounded = queue<T, single_producer, unbounded>;
template <class T> using mpsc_unbounded = queue<T, multi_producer, unbounded>;
}
