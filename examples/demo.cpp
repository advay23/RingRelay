#include "ringrelay/queue.hpp"
#include <iostream>
#include <string>
#include <thread>

int main() {
    ringrelay::spsc_bounded<std::string, 8> q;
    std::thread producer([&] {
        for (int i = 0; i < 5; ++i)
            while (!q.try_emplace("message " + std::to_string(i))) std::this_thread::yield();
    });
    for (int n = 0; n < 5;) {
        if (auto m = q.try_pop()) { std::cout << *m << '\n'; ++n; }
        else std::this_thread::yield();
    }
    producer.join();
}
