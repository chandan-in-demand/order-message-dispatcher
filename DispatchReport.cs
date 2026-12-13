namespace OrderMessageDispatcher;

public enum ProcessingOutcome
{
    /// <summary>Applied to the legacy system.</summary>
    Succeeded,

    /// <summary>Retries exhausted or non-retryable error; sent to the dead-letter queue.</summary>
    Failed,

    /// <summary>Never sent to the legacy system because an earlier message for the same order failed.</summary>
    Parked,
}

/// <summary>What happened to one message and when. Used to verify ordering and parallelism.</summary>
/// <param name="Start">When the first attempt started (time since the run began).</param>
/// <param name="End">When the last attempt finished.</param>
public sealed record ProcessingRecord(
    OrderMessage Message,
    string Worker,
    TimeSpan Start,
    TimeSpan End,
    int Attempts,
    ProcessingOutcome Outcome);

public sealed record DeadLetter(OrderMessage Message, string Reason);

public sealed record DispatchReport(
    IReadOnlyList<ProcessingRecord> Records,
    IReadOnlyList<DeadLetter> DeadLetters,
    TimeSpan Elapsed);
