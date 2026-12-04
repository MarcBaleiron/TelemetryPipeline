#include <gtest/gtest.h>
#include <cstdint>
#include <atomic>
#include <chrono>
#include <memory>
#include <thread>
#include <vector>

#include "bounded_queue.hpp"

template<typename T>
static void check_pop(BoundedQueue<T> &queue, T expected)
{
    auto result = queue.pop();
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(*result, expected);
}

TEST(BoundedQueueTest, Fifo)
{
    BoundedQueue<int> queue(3);

    queue.push(10);
    queue.push(20);
    queue.push(30);

    check_pop(queue, 10);
    check_pop(queue, 20);

    queue.push(40);
    queue.push(50);

    check_pop(queue, 30);
    check_pop(queue, 40);
    check_pop(queue, 50);
}

TEST(BoundedQueueTest, SupportsMoveOnlyValues)
{
    BoundedQueue<std::unique_ptr<int>> queue(1);

    ASSERT_TRUE(queue.push(std::make_unique<int>(42)));
    auto result = queue.pop();

    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(**result, 42);
}

TEST(BoundedQueueTest, TryPushAndPopFor)
{
    BoundedQueue<int> queue(1);

    queue.push(10);
    EXPECT_EQ(queue.try_push(20), false);

    queue.pop();
    constexpr auto timeout = std::chrono::milliseconds(10);
    const auto     start   = std::chrono::steady_clock::now();
    auto           result  = queue.pop_for(timeout);
    const auto     elapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start);

    EXPECT_EQ(result.has_value(), false);
    EXPECT_GE(elapsed.count(), timeout.count());
    EXPECT_LT(elapsed.count(), 2000);
}

TEST(BoundedQueueTest, SingleProducerConsumer)
{
    BoundedQueue<int>     queue(8); // Blocking is very probable, although not guaranteed
    constexpr std::size_t N = 100000;
    std::vector<int>      results;
    std::int64_t          sum          = 0;
    const auto            n64          = static_cast<std::int64_t>(N);
    std::int64_t          expected_sum = (n64 * (n64 - 1) / 2);

    std::thread consumer(
        [&]()
        {
            for (;;)
            {
                auto rslt = queue.pop();
                if (rslt == std::nullopt)
                {
                    return;
                }
                else
                {
                    sum += *rslt;
                    results.push_back(*rslt);
                }
            }
        });

    std::thread producer(
        [&]()
        {
            for (std::size_t i = 0; i < N; i++)
            {
                if (!queue.push(static_cast<int>(i)))
                {
                    break;
                }
            }
            queue.close();
        });

    consumer.join();
    producer.join();

    EXPECT_EQ(results.size(), N);
    EXPECT_EQ(sum, expected_sum);
    int expected_match = 0;
    for (int value: results)
    {
        EXPECT_EQ(value, expected_match++);
    }
}

TEST(BoundedQueueTest, FourProducersConsumersExactlyOnce)
{
    BoundedQueue<int>     queue(32);
    constexpr std::size_t NUM_PRODUCERS      = 4;
    constexpr std::size_t NUM_CONSUMERS      = 4;
    constexpr std::size_t ITEMS_PER_PRODUCER = 25000;
    constexpr std::size_t TOTAL_ITEMS        = NUM_PRODUCERS * ITEMS_PER_PRODUCER;

    std::vector<std::atomic<int>> counters(TOTAL_ITEMS);
    for (auto &counter: counters)
    {
        counter.store(0);
    }

    std::vector<std::thread> producers;
    std::vector<std::thread> consumers;

    for (std::size_t i = 0; i < NUM_CONSUMERS; i++)
    {
        consumers.emplace_back(
            [&]()
            {
                while (true)
                {
                    auto result = queue.pop();
                    if (!result.has_value())
                    {
                        return;
                    }
                    counters[*result].fetch_add(1, std::memory_order_relaxed);
                }
            });
    }

    for (std::size_t i = 0; i < NUM_PRODUCERS; i++)
    {
        producers.emplace_back(
            [&, i]()
            {
                const std::size_t start = i * ITEMS_PER_PRODUCER;
                const std::size_t end   = start + ITEMS_PER_PRODUCER;

                for (std::size_t id = start; id < end; id++)
                {
                    queue.push(static_cast<int>(id));
                }
            });
    }

    for (auto &producer: producers)
    {
        producer.join();
    }
    queue.close();

    for (auto &consumer: consumers)
    {
        consumer.join();
    }
    for (std::size_t i = 0; i < TOTAL_ITEMS; i++)
    {
        EXPECT_EQ(counters[i].load(), 1);
    }
}

TEST(BoundedQueueTest, CloseWakesBlockers)
{
    // Test 1: Close wakes blocked consumer
    {
        BoundedQueue<int> queue(1);
        std::atomic<bool> finished       = false;
        std::atomic<bool> correct_result = false;

        std::thread consumer(
            [&]()
            {
                auto result = queue.pop();

                correct_result.store(!result.has_value());
                finished.store(true);
            });

        std::this_thread::sleep_for(std::chrono::milliseconds(50));

        queue.close();
        consumer.join();

        EXPECT_EQ(finished.load(), true);
        EXPECT_EQ(correct_result.load(), true);
    }

    // Test 2: Close wakes blocked producer
    {
        BoundedQueue<int> queue(1);
        std::atomic<bool> finished       = false;
        std::atomic<bool> correct_result = false;

        queue.push(10);

        std::thread producer(
            [&]()
            {
                bool result = queue.push(20);

                correct_result.store(result == false);
                finished.store(true);
            });

        std::this_thread::sleep_for(std::chrono::milliseconds(50));

        queue.close();
        producer.join();

        EXPECT_EQ(finished.load(), true);
        EXPECT_EQ(correct_result.load(), true);

        auto remaining = queue.pop();
        ASSERT_TRUE(remaining.has_value());
        EXPECT_EQ(*remaining, 10);

        EXPECT_EQ(queue.pop().has_value(), false);
    }
}

TEST(BoundedQueueTest, PopForWakesOnClose)
{
    BoundedQueue<int>         queue(1);
    std::atomic<bool>         started        = false;
    std::atomic<bool>         returned_empty = false;
    std::chrono::milliseconds elapsed { 0 };

    std::thread consumer(
        [&]()
        {
            started.store(true);
            const auto start  = std::chrono::steady_clock::now();
            auto       result = queue.pop_for(std::chrono::seconds(5));
            elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start);
            returned_empty.store(!result.has_value());
        });

    while (!started.load())
    {
        std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    queue.close();
    consumer.join();

    EXPECT_EQ(returned_empty.load(), true);
    EXPECT_LT(elapsed.count(), 1000);
}

TEST(BoundedQueueTest, DrainAfterClose)
{
    BoundedQueue<int> queue(3);

    EXPECT_EQ(queue.push(10), true);
    EXPECT_EQ(queue.push(20), true);
    EXPECT_EQ(queue.push(30), true);

    queue.close();

    EXPECT_EQ(queue.push(40), false);
    EXPECT_EQ(queue.try_push(50), false);

    check_pop(queue, 10);
    check_pop(queue, 20);
    check_pop(queue, 30);

    EXPECT_EQ(queue.pop().has_value(), false);
    EXPECT_EQ(queue.pop_for(std::chrono::milliseconds(10)).has_value(), false);

    EXPECT_EQ(queue.closed(), true);
    EXPECT_EQ(queue.size(), std::size_t { 0 });
}