#pragma once
#include <condition_variable>
#include <optional>
#include <cstddef>
#include <chrono>
#include <mutex>
#include <queue>

template<typename T>
class BoundedQueue
{
public:
    explicit BoundedQueue(std::size_t capacity);

    // Blocks while full. Returns false if the queue was closed.
    bool push(T item);

    // Never blocks. Returns false if full or closed.
    bool try_push(T item);

    // Blocks while empty. Returns nullopt once closed AND drained.
    std::optional<T> pop();

    // Waits up to the timeout. Returns nullopt on timeout or closed+drained.
    template<typename Rep, typename Period>
    std::optional<T> pop_for(std::chrono::duration<Rep, Period> timeout);

    // Wakes everyone. After close, push fails, and pop drains remaining items.
    void close();

    // The returned size is immediately stale under concurrent access; use for diagnostics only.
    std::size_t size() const;
    bool        closed() const;

private:
    mutable std::mutex      mtx_;
    std::condition_variable not_empty_;
    std::condition_variable not_full_;
    std::queue<T>           q_;
    std::size_t             capacity_;
    bool                    closed_ = false;
};