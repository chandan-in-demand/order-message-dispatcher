using System.Collections.Concurrent;

namespace OrderMessageDispatcher;

/// <summary>A failure worth retrying, such as a timeout, connection reset or HTTP 503.</summary>
public sealed class TransientInventoryException(string message) : Exception(message);

/// <summary>
/// The legacy system rejected the message outright, for example "cannot cancel an order that
/// does not exist". Retrying will not help.
/// </summary>
public sealed class FatalInventoryException(string message) : Exception(message);

/// <summary>
/// Simulates the legacy Inventory System. It is deliberately strict: an Update or Cancel for an
/// order it has not seen is a fatal error, which is exactly the failure in the problem statement.
/// That makes it a built-in correctness check: if the dispatcher ever reordered two messages for
/// the same OrderId, this class would throw.
/// </summary>
public sealed class LegacyInventorySystem
{
    private enum OrderState
    {
        Created,
        Cancelled,
    }

    // All workers call into this concurrently (for different OrderIds), so it must be thread-safe.
    private readonly ConcurrentDictionary<int, OrderState> _orders = new();

    // How many more times a given (OrderId, Event) should fail before it succeeds. Used only to demo
    // the failure path; int.MaxValue means "always fail".
    private readonly ConcurrentDictionary<(int OrderId, OrderEvent Event), int> _remainingFailures;

    public LegacyInventorySystem(IReadOnlyDictionary<(int OrderId, OrderEvent Event), int>? injectedFailures = null)
    {
        _remainingFailures = new(injectedFailures ?? new Dictionary<(int OrderId, OrderEvent Event), int>());
    }

    public async Task ApplyAsync(OrderMessage message, CancellationToken cancellationToken)
    {
        // Each message takes a random 100-500 ms to process.
        await Task.Delay(Random.Shared.Next(100, 501), cancellationToken);

        ThrowIfFailureInjected(message);

        // Each check-and-change below is a single atomic ConcurrentDictionary operation.
        switch (message.Event)
        {
            case OrderEvent.Create:
                if (!_orders.TryAdd(message.OrderId, OrderState.Created))
                    throw new FatalInventoryException($"Order {message.OrderId} already exists.");
                break;

            case OrderEvent.Update:
                if (!_orders.TryGetValue(message.OrderId, out var state) || state != OrderState.Created)
                    throw new FatalInventoryException($"Cannot update order {message.OrderId}: it does not exist or is cancelled.");
                break;

            case OrderEvent.Cancel:
                if (!_orders.TryUpdate(message.OrderId, OrderState.Cancelled, OrderState.Created))
                    throw new FatalInventoryException($"Cannot cancel order {message.OrderId}: it does not exist or is already cancelled.");
                break;

            default:
                throw new ArgumentOutOfRangeException(nameof(message), message.Event, "Unknown order event.");
        }
    }

    private void ThrowIfFailureInjected(OrderMessage message)
    {
        var key = (message.OrderId, message.Event);

        // The read and the write are not one atomic step, and they don't need to be. The dispatcher
        // never processes the same OrderId on two threads at once, so nothing else touches this key.
        if (_remainingFailures.TryGetValue(key, out var remaining) && remaining > 0)
        {
            _remainingFailures[key] = remaining - 1;
            throw new TransientInventoryException("Legacy inventory system timed out.");
        }
    }
}
