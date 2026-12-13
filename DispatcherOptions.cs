namespace OrderMessageDispatcher;

public sealed record DispatcherOptions
{
    /// <summary>Number of parallel consumer tasks. Each one owns exactly one partition.</summary>
    public int WorkerCount { get; init; } = 3;

    /// <summary>Messages buffered per partition before the dispatcher waits (back-pressure).</summary>
    public int PartitionCapacity { get; init; } = 100;

    /// <summary>Total attempts for a message that keeps failing with a transient error.</summary>
    public int MaxAttempts { get; init; } = 3;

    /// <summary>Delay before the first retry; doubles on every further attempt.</summary>
    public TimeSpan RetryBaseDelay { get; init; } = TimeSpan.FromMilliseconds(50);
}
