# TelemetryPipeline

## Bounded queue design

The queue is protected by one mutex and uses two condition variables:

- `not_empty_` is for consumers waiting for an item.
- `not_full_` is for producers waiting for capacity.

All queue state, including `closed_`, is read or changed while holding the mutex.

### Predicate waits

Every condition-variable wait must check its condition with a predicate:

```cpp
not_empty_.wait(lock, [&] { return !q_.empty() || closed_; });
not_full_.wait(lock, [&] { return q_.size() < capacity_ || closed_; });
```

The predicate overload rechecks the condition after every wake-up. A thread can wake spuriously, or another consumer can take the only item before this consumer reacquires the mutex. A bare `if (q_.empty()) wait(lock)` checks only before sleeping; after waking, it can continue even though the queue is still empty. That can lead to reading from an empty queue or incorrectly treating the wake-up as an item. Use a predicate (equivalent to a `while` loop) so the thread proceeds only when the condition is true.

The same rule applies to `pop_for`: its wait predicate must be `!q_.empty() || closed_`; timeout still produces `nullopt` if there is no item to return.

### Wake-up conditions and shutdown

The `closed_` term belongs in both blocking predicates. It makes closure a wake-up condition for both kinds of waiter:

- A consumer waits for **not empty OR closed**.
- A producer waits for **not full OR closed**.

`close()` sets `closed_` while holding the mutex, then notifies all waiters on both condition variables. Producers wake and fail rather than enqueueing after closure. Consumers wake and continue taking queued items; they return `nullopt` only when the queue is both closed and empty. Returning `nullopt` as soon as closure is observed would discard items that were accepted before `close()`.

| Queue state | `push` | `try_push` | `pop` / `pop_for` |
| --- | --- | --- | --- |
| Open, has space and has items | Enqueue and return `true` | Enqueue and return `true` | Remove and return an item |
| Open, has space and is empty | Enqueue and return `true` | Enqueue and return `true` | Wait; timed pop returns `nullopt` on timeout |
| Open, full | Wait for space | Return `false` | Remove and return an item |
| Closed, non-empty | Return `false` | Return `false` | Drain one item |
| Closed, empty | Return `false` | Return `false` | Return `nullopt` |

`pop_for` follows the same drain-on-close behavior as `pop`; it returns `nullopt` when the timeout expires without an item, or when the queue is closed and drained. Repeated calls to `close()` should be harmless.

`pop_for` checks both the timed wait result (`found`) and the queue state. `!found` means the wait timed out; if the predicate was satisfied but `q_` is empty, the queue must be closed and drained. Therefore `!found || q_.empty()` handles both reasons to return `nullopt`, while still allowing queued items to be drained after close.

### Why two condition variables

With one condition variable and `notify_one`, producers and consumers share a pool of waiters even though they need opposite state changes. For example, a `pop()` can free a slot and notify a consumer waiting for an item instead of a producer waiting for space. The consumer goes back to waiting, while the producer remains asleep even though it can proceed. Using `notify_all` on one condition variable avoids that particular wrong-waiter problem, but needlessly wakes threads whose conditions are still false.

Separate condition variables target the appropriate waiter class: a successful push notifies `not_empty_`, and a successful pop notifies `not_full_`. Closing is different: it changes the predicate for both groups, so `close()` notifies all waiters on both condition variables.

### Notifications and the mutex

Update the queue state while holding the mutex, then release the mutex before notifying the relevant condition variable. Notifying while still holding the lock is also correct, but the awakened thread cannot reacquire the mutex until the notifier releases it. It may wake only to block immediately on that lock—the “hurry up and wait” problem. Notifying after unlocking avoids that needless contention while preserving the state change and predicate check under the mutex.

There is a lifetime requirement: the queue, including its condition variables, must remain alive until each operation has finished notifying. Destruction must not race with queue operations. In this project, queues outlive their worker threads, and the threads are joined before the queues are destroyed.

### `size()` in concurrent code

`size()` returns a synchronized snapshot, but another thread can change the queue immediately after the call returns. It is therefore useful for diagnostics and monitoring only; do not use it to decide whether a subsequent push or pop is safe. Let the queue operation itself perform the check atomically.

```cpp
// The returned size is immediately stale under concurrent access; use for diagnostics only.
std::size_t size() const;
```

### Implementation and tests

`BoundedQueue` is a template implemented in `include/bounded_queue.hpp`; it does not need a separate `.cpp` implementation. The unit tests cover FIFO behavior, producer-consumer operation, closure and draining, timed waits, and move-only values such as `std::unique_ptr<int>`.