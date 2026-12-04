#pragma once
#include <condition_variable>
#include <stdexcept>
#include <optional>
#include <cstddef>
#include <utility>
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

template<typename T>
BoundedQueue<T>::BoundedQueue(std::size_t capacity) : capacity_(capacity)
{
    if (capacity == 0)
    {
        throw std::invalid_argument("BoundedQueue capacity must be greater than zero");
    }
}

template<typename T>
bool BoundedQueue<T>::push(T item)
{
    std::unique_lock<std::mutex> lock(mtx_);
    not_full_.wait(lock, [this] { return q_.size() < capacity_ || closed_; });

    if (closed_)
    {
        return false;
    }

    q_.push(std::move(item));
    lock.unlock();
    not_empty_.notify_one();

    return true;
}

template<typename T>
bool BoundedQueue<T>::try_push(T item)
{
    std::unique_lock<std::mutex> lock(mtx_);
    if (q_.size() >= capacity_)
    {
        return false;
    }
    if (closed_)
    {
        return false;
    }

    q_.push(std::move(item));
    lock.unlock();
    not_empty_.notify_one();

    return true;
}

template<typename T>
std::optional<T> BoundedQueue<T>::pop()
{
    std::unique_lock<std::mutex> lock(mtx_);
    not_empty_.wait(lock, [this] { return !q_.empty() || closed_; });

    if (q_.empty())
    {
        return std::nullopt;
    }

    T item = std::move(q_.front());
    q_.pop();
    lock.unlock();
    not_full_.notify_one();

    return item;
}

template<typename T>
template<typename Rep, typename Period>
std::optional<T> BoundedQueue<T>::pop_for(std::chrono::duration<Rep, Period> timeout)
{
    std::unique_lock<std::mutex> lock(mtx_);
    bool                         found = not_empty_.wait_for(lock, timeout, [this] { return !q_.empty() || closed_; });

    if (!found || q_.empty())
    {
        return std::nullopt;
    }

    T item = std::move(q_.front());
    q_.pop();
    lock.unlock();
    not_full_.notify_one();

    return item;
}

template<typename T>
void BoundedQueue<T>::close()
{
    std::unique_lock<std::mutex> lock(mtx_);
    closed_ = true;
    lock.unlock();
    not_empty_.notify_all();
    not_full_.notify_all();
}

template<typename T>
std::size_t BoundedQueue<T>::size() const
{
    std::unique_lock<std::mutex> lock(mtx_);
    std::size_t                  value = q_.size();

    return value;
}

template<typename T>
bool BoundedQueue<T>::closed() const
{
    std::unique_lock<std::mutex> lock(mtx_);
    return closed_;
}