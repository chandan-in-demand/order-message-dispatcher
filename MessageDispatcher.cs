using System.Collections.Concurrent;
using System.Threading.Channels;

namespace OrderMessageDispatcher;

// =====================================================================================================
// WHY THIS CONCURRENCY MODEL: partition by key ("one OrderId always goes to the same worker")
// =====================================================================================================
// The requirement has two goals that pull against each other:
//   * throughput: different orders should be processed in parallel, and
//   * correctness: messages for the same OrderId must be processed strictly one after another.
//
// The dispatcher reads the source queue in order and hashes each OrderId to one of N partitions
// (N = 3 workers). Each partition is a FIFO Channel<T> with exactly one consumer task:
//
//   source queue --> dispatcher --hash(OrderId) % 3--+--> partition A --> Worker A  (Order 3)
//                                                    +--> partition B --> Worker B  (Order 1: Create, Cancel)
//                                                    +--> partition C --> Worker C  (Order 2: Create, Update)
//
//   * Ordering by construction. Both Order 1 messages land in the same FIFO channel, and its single
//     worker awaits each message to completion before reading the next. So "Order 1 Cancel" cannot
//     start before "Order 1 Create" has finished. No lock is needed; it is not even possible for two
//     workers to hold messages for the same order.
//   * Parallelism. Different OrderIds are spread across partitions and processed by different workers
//     at the same time.
//   * No locks, so no deadlocks. Workers share no mutable state apart from append-only
//     ConcurrentQueue sinks, and nothing is ever locked across an await. Every partition is completed
//     in a finally block, so every worker always gets its "no more messages" signal.
//   * Back-pressure. Partitions are bounded, so a slow consumer slows intake down instead of filling
//     up memory.
// Real brokers use the same model: Kafka partition keys, Azure Service Bus sessions (SessionId =
// OrderId), and RabbitMQ's consistent-hash exchange with single-active-consumer queues.
//
// Alternatives considered and rejected:
//   * Competing consumers plus a per-OrderId lock (ConcurrentDictionary<int, SemaphoreSlim>). This gives
//     mutual exclusion but NOT ordering. If Worker A takes Create and Worker B takes Cancel, B can still
//     get the lock first: SemaphoreSlim does not guarantee FIFO, and A may not even have reached the
//     lock yet. That is the original bug, just moved somewhere else.
//   * Chaining tasks per order (ConcurrentDictionary<int, Task>, each message awaits the previous one).
//     It is correct and has no head-of-line blocking. But concurrency is unbounded unless you throttle
//     it separately, and the dictionary needs careful cleanup. More moving parts for no gain here.
//
// Trade-off accepted: head-of-line blocking. Two busy orders that hash to the same partition wait for
// each other, even if another worker is idle. In production you would reduce this by using more
// partitions than workers, or a "sticky" router that pins a key to a worker only while it has
// messages in flight.
//
// =====================================================================================================
// WHAT HAPPENS IF A "CREATE" FAILS?
// =====================================================================================================
//  1. Transient errors (timeouts, 503s) are retried in place, with exponential backoff (50 ms, 100 ms,
//     ...). Retrying inside the worker is deliberate: the partition waits, so the Cancel behind the
//     Create still cannot overtake it. Putting the failed message back at the end of the queue would
//     break ordering.
//  2. If every attempt fails, or the error is not retryable, the Create goes to the dead-letter queue
//     and its OrderId is marked as blocked on that worker.
//  3. Every later message for a blocked OrderId (here, the Cancel) is "parked" in the dead-letter
//     queue too, without being sent to the legacy system. Sending it would cause exactly the fatal
//     "cannot cancel an order that doesn't exist" error. Parking keeps the order's full history in
//     order, so an operator can fix the cause and replay Create then Cancel.
//  4. Other orders are not affected. The worker moves on, so a poison message never stalls the
//     partition, and Orders 2 and 3 keep flowing.
// Scenario 2 in Program.cs demonstrates both the transient and the persistent failure path.
// =====================================================================================================

/// <summary>
/// Routes messages from a single source queue to <see cref="DispatcherOptions.WorkerCount"/> parallel
/// workers. Messages for the same OrderId are processed strictly in order; messages for different
/// OrderIds are processed in parallel.
/// </summary>
public sealed class MessageDispatcher
{
    private static readonly ConsoleColor[] WorkerColors = [ConsoleColor.Cyan, ConsoleColor.Green, ConsoleColor.Magenta];

    private readonly Func<OrderMessage, CancellationToken, Task> _handler;
    private readonly DispatcherOptions _options;
    private readonly ConsoleLog _log;

    // All workers append to these at the same time, so they must be thread-safe.
    private readonly ConcurrentQueue<ProcessingRecord> _records = new();
    private readonly ConcurrentQueue<DeadLetter> _deadLetters = new();

    private int _started;

    /// <param name="handler">Applies one message downstream (here: the legacy inventory system).</param>
    public MessageDispatcher(Func<OrderMessage, CancellationToken, Task> handler, DispatcherOptions options, ConsoleLog log)
    {
        ArgumentNullException.ThrowIfNull(handler);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(log);
        ArgumentOutOfRangeException.ThrowIfLessThan(options.WorkerCount, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(options.PartitionCapacity, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(options.MaxAttempts, 1);

        _handler = handler;
        _options = options;
        _log = log;
    }

    /// <summary>
    /// Consumes <paramref name="source"/> until it is completed, then waits for every worker to drain
    /// its partition. A dispatcher instance can be run once.
    /// </summary>
    public async Task<DispatchReport> RunAsync(ChannelReader<OrderMessage> source, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(source);
        if (Interlocked.Exchange(ref _started, 1) == 1)
            throw new InvalidOperationException("A MessageDispatcher can only be run once.");

        var partitions = Enumerable.Range(0, _options.WorkerCount)
            .Select(_ => Channel.CreateBounded<OrderMessage>(new BoundedChannelOptions(_options.PartitionCapacity)
            {
                SingleReader = true,                    // exactly one worker per partition, so FIFO holds end to end
                SingleWriter = true,                    // only the routing loop below writes
                FullMode = BoundedChannelFullMode.Wait, // back-pressure; never drop a message
            }))
            .ToArray();

        // Cancelled by the caller, or by a worker that crashed (see ConsumePartitionAsync).
        using var routingCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        // Start the consumers before routing anything, so they pick messages up immediately.
        var workers = partitions
            .Select((partition, workerId) => ConsumePartitionAsync(workerId, partition.Reader, routingCts, cancellationToken))
            .ToArray();

        // Each call above ran its worker only as far as its first pause (an empty partition), then
        // returned an unfinished Task. That is why we get here before any message has been routed.
        _log.Trace("Dispatcher", $"all {workers.Length} ConsumePartitionAsync calls returned; task status: " +
            $"{string.Join(", ", workers.Select(w => w.Status).Distinct())} (paused, not finished)");

        try
        {
            // This loop is the only reader of the source and the only writer to the partitions, so it
            // never changes the relative order of two messages for the same OrderId.
            await foreach (var message in source.ReadAllAsync(routingCts.Token))
            {
                var workerId = GetPartition(message.OrderId);
                _log.Write("Dispatcher", $"ROUTE  {message} -> {WorkerName(workerId)}", ConsoleColor.DarkGray);

                // This completes immediately unless the partition is full. If that partition's worker is
                // paused waiting for a message, the write also queues it to resume on the thread pool.
                var write = partitions[workerId].Writer.WriteAsync(message, routingCts.Token);
                if (!write.IsCompleted)
                    _log.Trace("Dispatcher", $"{WorkerName(workerId)}'s partition is full: pausing the router until it has room (back-pressure)");
                await write;
            }

            _log.Trace("Dispatcher", "source queue is empty and completed: routing finished");
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            // A worker crashed and aborted routing. Task.WhenAll below rethrows that worker's exception.
        }
        finally
        {
            // Always complete every partition, whether we finished, were cancelled or failed, so each
            // worker's ReadAllAsync loop ends once it has drained and nothing waits forever.
            foreach (var partition in partitions)
                partition.Writer.TryComplete();
        }

        _log.Trace("Dispatcher", "partitions completed; pausing at Task.WhenAll until every worker finishes");
        await Task.WhenAll(workers);
        _log.Trace("Dispatcher", "resumed: all workers finished");

        return new DispatchReport([.. _records], [.. _deadLetters], _log.Elapsed);
    }

    // The same OrderId always maps to the same partition. The uint cast keeps the result non-negative
    // even for negative hash codes. int.GetHashCode() is the value itself. For string keys shared
    // across processes you would need a stable hash, because string.GetHashCode() is randomised per
    // process.
    private int GetPartition(int orderId) => (int)((uint)orderId.GetHashCode() % (uint)_options.WorkerCount);

    private async Task ConsumePartitionAsync(
        int workerId,
        ChannelReader<OrderMessage> partition,
        CancellationTokenSource routingCts,
        CancellationToken cancellationToken)
    {
        var worker = WorkerName(workerId);

        // OrderIds whose earlier message failed for good. Only this worker ever sees those OrderIds
        // (same OrderId, same partition), so a plain HashSet is safe: owning the partition replaces
        // the need for a lock.
        var blockedOrders = new HashSet<int>();

        _log.Trace(worker, "started");

        try
        {
            // This is what `await foreach (var message in partition.ReadAllAsync())` does internally,
            // written out so the trace can show each pause and resume.
            while (true)
            {
                // This completes immediately if a message is already waiting. Otherwise it stays
                // unfinished until the router writes to (or completes) this partition, and the await
                // below pauses this worker without holding a thread.
                var waitForMessage = partition.WaitToReadAsync(cancellationToken);
                var willPause = !waitForMessage.IsCompleted;
                if (willPause)
                    _log.Trace(worker, "partition empty: pausing at WaitToReadAsync; this thread goes back to the pool");

                if (!await waitForMessage)
                    break; // the partition is completed and empty, so no more messages will come

                if (willPause)
                    _log.Trace(worker, "resumed: the router wrote a message into this partition");

                // One message at a time: the next read happens only after the previous message has fully
                // completed, retries included. This sequential await is what guarantees that
                // "Order 1 Cancel" cannot start until "Order 1 Create" has finished.
                while (partition.TryRead(out var message))
                {
                    if (blockedOrders.Contains(message.OrderId))
                    {
                        Park(workerId, message);
                        continue;
                    }

                    if (!await ProcessWithRetryAsync(workerId, message, cancellationToken))
                        blockedOrders.Add(message.OrderId);
                }
            }

            _log.Trace(worker, "partition completed and empty: worker finished");
        }
        catch when (!cancellationToken.IsCancellationRequested)
        {
            // Should be unreachable: ProcessWithRetryAsync turns every per-message failure into a dead
            // letter. But if a worker did die, nothing would drain its bounded partition and the routing
            // loop would block on WriteAsync forever. Abort routing instead of deadlocking, and let the
            // error surface.
            routingCts.Cancel();
            throw;
        }
    }

    /// <returns>true if the message was applied; false if it was dead-lettered.</returns>
    private async Task<bool> ProcessWithRetryAsync(int workerId, OrderMessage message, CancellationToken cancellationToken)
    {
        var worker = WorkerName(workerId);
        var color = WorkerColors[workerId % WorkerColors.Length];
        var start = _log.Elapsed;

        for (var attempt = 1; ; attempt++)
        {
            _log.Write(worker, $"START  {message}" + (attempt > 1 ? $" (attempt {attempt}/{_options.MaxAttempts})" : ""), color);
            try
            {
                // ApplyAsync runs on this thread until its Task.Delay, then returns an unfinished Task.
                var applying = _handler(message, cancellationToken);
                if (!applying.IsCompleted)
                    _log.Trace(worker, "ApplyAsync is still running (inside its Task.Delay): pausing; this thread goes back to the pool");
                await applying;
                _log.Trace(worker, "resumed: ApplyAsync finished");

                var end = _log.Elapsed;
                _log.Write(worker, $"DONE   {message} ({(end - start).TotalMilliseconds:0} ms)", color);
                _records.Enqueue(new ProcessingRecord(message, worker, start, end, attempt, ProcessingOutcome.Succeeded));
                return true;
            }
            catch (TransientInventoryException ex) when (attempt < _options.MaxAttempts && !cancellationToken.IsCancellationRequested)
            {
                // Retry here, in this worker, while the rest of the partition waits. That is what keeps
                // the next message for this order from overtaking this one.
                var backoff = _options.RetryBaseDelay * Math.Pow(2, attempt - 1);
                _log.Write(worker, $"RETRY  {message}: {ex.Message} Retrying in {backoff.TotalMilliseconds:0} ms.", ConsoleColor.Yellow);
                _log.Trace(worker, "pausing at Task.Delay for the backoff; this thread goes back to the pool");
                await Task.Delay(backoff, cancellationToken);
                _log.Trace(worker, "resumed after the backoff");
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                // Out of retries, or not retryable. Dead-letter the message and keep the worker alive.
                var end = _log.Elapsed;
                _log.Write(worker, $"FAILED {message} after {attempt} attempt(s): {ex.Message} -> dead-letter queue", ConsoleColor.Red);
                _records.Enqueue(new ProcessingRecord(message, worker, start, end, attempt, ProcessingOutcome.Failed));
                _deadLetters.Enqueue(new DeadLetter(message, ex.Message));
                return false;
            }
        }
    }

    private void Park(int workerId, OrderMessage message)
    {
        var worker = WorkerName(workerId);
        var now = _log.Elapsed;
        _log.Write(worker, $"PARKED {message} -> dead-letter queue (an earlier message for Order {message.OrderId} failed)", ConsoleColor.DarkYellow);
        _records.Enqueue(new ProcessingRecord(message, worker, now, now, Attempts: 0, ProcessingOutcome.Parked));
        _deadLetters.Enqueue(new DeadLetter(message, $"Parked: an earlier message for Order {message.OrderId} failed; not sent to avoid an out-of-order apply."));
    }

    private static string WorkerName(int workerId) =>
        workerId < 26 ? $"Worker {(char)('A' + workerId)}" : $"Worker {workerId}";
}
