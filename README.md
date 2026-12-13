# Order Message Dispatcher

A .NET 8 console app that processes Order Management System (OMS) events with **3 parallel workers**. Messages for the same `OrderId` are processed strictly in order. Messages for different orders are processed in parallel.

## Run

```bash
git clone https://github.com/chandan-in-demand/order-message-dispatcher.git
cd order-message-dispatcher
dotnet run
```

The exit code is `0` when every check passes and `1` when any check fails.

To see how the workers wait and resume, add `--trace`:

```bash
dotnet run -- --trace
```

Every line then shows the thread that wrote it, and extra `·` lines mark each time a worker or the dispatcher pauses at an `await` and later resumes.

The app runs two scenarios:

1. **Required input.** The five messages from the brief, in the given order.
2. **What happens if a Create fails?** The same input with injected failures:
   - Order 2 Create times out once, and the retry succeeds.
   - Order 1 Create fails every attempt.

## Approach: partition by OrderId

```
source queue ─► dispatcher ─ hash(OrderId) % 3 ─┬─► partition A ─► Worker A   (Order 3)
                                                ├─► partition B ─► Worker B   (Order 1: Create → Cancel)
                                                └─► partition C ─► Worker C   (Order 2: Create → Update)
```

- **Routing.** The same `OrderId` always goes to the same bounded `Channel<T>`.
- **One reader per channel.** Each channel has exactly one worker, and that worker awaits each message to completion before reading the next one. As a result, Order 1's Cancel *cannot* start before its Create finishes. No lock is needed.
- **Parallelism.** Different orders go to different workers, so they run at the same time.
- **No deadlocks.**
  - Locks are never held across an `await`.
  - Partitions are always completed in a `finally` block.
  - A crashed worker aborts routing instead of leaving the dispatcher blocked on a full channel.

## Why this approach

- **Ordering comes from the structure, not from locks.** A per-order lock with competing consumers gives mutual exclusion but not ordering. If two workers each take a message for Order 1, the Cancel can still get the lock first. Sending both messages to one single-reader queue makes the wrong order impossible.
- **Parallelism is bounded and predictable.** Exactly `WorkerCount` messages are in flight at once, so the legacy system never receives more concurrent calls than you configure.
- **It maps directly onto real message brokers.** Kafka partition keys and Azure Service Bus sessions work the same way, so moving from this in-memory simulation to a real bus doesn't change the design.

The full reasoning, including the alternatives that were rejected, is in the comment at the top of [MessageDispatcher.cs](MessageDispatcher.cs).

## How it scales

**Within one process**

- **Throughput grows with `WorkerCount`,** provided there are enough different orders to keep the workers busy. At an average of 300 ms per message, each worker handles about 3 messages a second. 3 workers give about 10 a second, and 30 workers about 100. Changing it is one setting in `DispatcherOptions`.
- **Workers are cheap.** A waiting worker holds no thread (`async`/`await`), so even hundreds of workers cost little. The practical limit is how many concurrent calls the legacy system can handle, not threads.
- **Memory is bounded.** At most `WorkerCount × PartitionCapacity` messages are buffered (3 × 100 = 300). Beyond that, back-pressure pauses the router, and the rest of the messages stay in the broker.
- **The router isn't the bottleneck.** For each message it does a hash and an enqueue, which takes microseconds, against 100–500 ms of processing.

**Limits**

- **One order is always processed one message at a time.** The requirement itself rules out parallelism within an order, so throughput comes from having many different orders.
- **Busy orders slow down their neighbours.** Orders that share a partition wait for each other, and a full partition pauses the router for everyone. To reduce this, use more partitions than workers, or a "sticky" router that pins an order to a worker only while it has messages in flight.

**Across machines**

- **Partition at the broker.** In-memory partitioning only orders messages within one process. With several instances, the broker does the partitioning: Service Bus sessions with `SessionId = OrderId`, or Kafka with `OrderId` as the message key. The broker gives each session or partition to one consumer at a time, and inside each instance the same per-partition loop applies unchanged.
- **Resize with care.** Changing the partition count changes which partition each `OrderId` maps to. Drain in-flight messages first, or rely on the broker's rebalancing.

## If a Create fails

1. **Transient errors are retried in place,** with exponential backoff. The partition waits during the retry, so the Cancel behind the Create still can't overtake it.
2. **After the last retry,** the Create goes to the dead-letter queue and the order is marked as blocked.
3. **Later messages for that order are parked.** Here that is the Cancel: it goes to the dead-letter queue and is *never sent* to the legacy system. Both messages stay in their original order, ready to replay.
4. **Other orders keep flowing.**

## Sample output (Scenario 1)

```
[    9 ms] Dispatcher ROUTE  #1 Order 1 Create -> Worker B
[   11 ms] Dispatcher ROUTE  #2 Order 2 Create -> Worker C
[   11 ms] Dispatcher ROUTE  #3 Order 1 Cancel -> Worker B
[   11 ms] Dispatcher ROUTE  #4 Order 3 Create -> Worker A
[   11 ms] Dispatcher ROUTE  #5 Order 2 Update -> Worker C
[   14 ms] Worker C   START  #2 Order 2 Create
[   14 ms] Worker B   START  #1 Order 1 Create
[   14 ms] Worker A   START  #4 Order 3 Create
[  186 ms] Worker A   DONE   #4 Order 3 Create (173 ms)
[  445 ms] Worker C   DONE   #2 Order 2 Create (431 ms)
[  445 ms] Worker C   START  #5 Order 2 Update
[  461 ms] Worker B   DONE   #1 Order 1 Create (448 ms)
[  462 ms] Worker B   START  #3 Order 1 Cancel
[  569 ms] Worker B   DONE   #3 Order 1 Cancel (107 ms)
[  729 ms] Worker C   DONE   #5 Order 2 Update (284 ms)

Timeline (█ processed, ▒ failed; full width = 730 ms)
  Order 1 Create Worker B | ████████████████████████               |   14 ms ->  461 ms
  Order 1 Cancel Worker B |                         ██████         |  461 ms ->  569 ms
  Order 2 Create Worker C | ███████████████████████                |   14 ms ->  445 ms
  Order 2 Update Worker C |                        ████████████████|  445 ms ->  729 ms
  Order 3 Create Worker A | █████████                              |   14 ms ->  186 ms

Checks
  ✓ Order 1 Cancel waited for Order 1 Create: that finished at 461.2 ms, Cancel started at 461.5 ms
  ✓ Order 2 Update waited for Order 2 Create: that finished at 445.0 ms, Update started at 445.1 ms
  ✓ Order 1 was processed in parallel with Order(s) 2, 3
  ✓ Order 2 was processed in parallel with Order(s) 1, 3
  ✓ Order 3 was processed in parallel with Order(s) 1, 2
  ✓ Up to 3 messages in flight at once: finished in 730 ms, versus about 1443 ms one at a time
```

Timings vary between runs because each message takes a random 100–500 ms. The checks are computed from the recorded timestamps, not hard-coded.

## Files

| File | Purpose |
|---|---|
| [MessageDispatcher.cs](MessageDispatcher.cs) | Routing, workers, retries, dead-lettering, and the design rationale |
| [LegacyInventorySystem.cs](LegacyInventorySystem.cs) | Simulated downstream system. It throws if it receives Cancel or Update before Create, so it doubles as a correctness check. |
| [Program.cs](Program.cs) | Builds the simulated queue and runs both scenarios |
| [ReportPrinter.cs](ReportPrinter.cs) | Timeline and ordering/parallelism checks |
| [OrderMessage.cs](OrderMessage.cs), [DispatcherOptions.cs](DispatcherOptions.cs), [DispatchReport.cs](DispatchReport.cs), [ConsoleLog.cs](ConsoleLog.cs) | Supporting types |

## Beyond this exercise (production notes)

- **Idempotency.** Brokers deliver at least once, so a Create can arrive twice. The handler should de-duplicate on the message ID.
- **Durable failure state.** The blocked-order set and the dead-letter queue should be durable and should raise alerts.
