namespace OrderMessageDispatcher;

/// <summary>
/// Prints a timeline of what ran when, then checks the two required properties against the recorded
/// timestamps instead of just claiming them:
///   1. messages for the same OrderId never overlap and run in queue order;
///   2. different OrderIds are processed at the same time.
/// </summary>
public static class ReportPrinter
{
    private const int ChartWidth = 40;

    /// <returns>true if every check passed.</returns>
    public static bool Print(DispatchReport report)
    {
        PrintTimeline(report);

        Console.WriteLine();
        Console.WriteLine("Checks");
        var passed = CheckSameOrderIsSequential(report.Records);
        passed &= CheckDifferentOrdersRanInParallel(report);

        PrintDeadLetters(report.DeadLetters);
        return passed;
    }

    private static void PrintTimeline(DispatchReport report)
    {
        var totalMs = Math.Max(1, report.Elapsed.TotalMilliseconds);

        Console.WriteLine();
        Console.WriteLine($"Timeline (█ processed, ▒ failed; full width = {totalMs:0} ms)");
        foreach (var r in report.Records.OrderBy(r => r.Message.OrderId).ThenBy(r => r.Message.SequenceNumber))
        {
            var timing = r.Outcome == ProcessingOutcome.Parked
                ? "parked, not sent"
                : $"{Ms(r.Start),7} -> {Ms(r.End),7}";
            Console.WriteLine($"  Order {r.Message.OrderId} {r.Message.Event,-6} {r.Worker} |{Bar(r, totalMs)}| {timing}");
        }
    }

    private static bool CheckSameOrderIsSequential(IReadOnlyList<ProcessingRecord> records)
    {
        var passed = true;
        foreach (var order in records.GroupBy(r => r.Message.OrderId).OrderBy(g => g.Key))
        {
            var history = order.OrderBy(r => r.Message.SequenceNumber).ToList();
            for (var i = 1; i < history.Count; i++)
            {
                var (previous, current) = (history[i - 1], history[i]);
                var name = $"Order {order.Key} {current.Message.Event}";

                if (current.Outcome == ProcessingOutcome.Parked)
                {
                    Pass($"{name} was parked and never sent to the legacy system, because an earlier message for Order {order.Key} failed");
                }
                else if (current.Start >= previous.End)
                {
                    Pass($"{name} waited for Order {order.Key} {previous.Message.Event}: that finished at {PreciseMs(previous.End)}, {current.Message.Event} started at {PreciseMs(current.Start)}");
                }
                else
                {
                    Fail($"{name} started at {PreciseMs(current.Start)}, BEFORE Order {order.Key} {previous.Message.Event} finished at {PreciseMs(previous.End)}");
                    passed = false;
                }
            }
        }
        return passed;
    }

    private static bool CheckDifferentOrdersRanInParallel(DispatchReport report)
    {
        var processed = report.Records.Where(r => r.Outcome != ProcessingOutcome.Parked).ToList();
        var orderIds = processed.Select(r => r.Message.OrderId).Distinct().Order().ToList();

        foreach (var orderId in orderIds)
        {
            var concurrentWith = processed
                .Where(other => other.Message.OrderId != orderId
                    && processed.Any(r => r.Message.OrderId == orderId && Overlaps(r, other)))
                .Select(other => other.Message.OrderId)
                .Distinct()
                .Order()
                .ToList();

            if (concurrentWith.Count > 0)
                Pass($"Order {orderId} was processed in parallel with Order(s) {string.Join(", ", concurrentWith)}");
        }

        var peak = PeakConcurrency(processed);
        var oneAtATimeMs = processed.Sum(r => (r.End - r.Start).TotalMilliseconds);
        var summary = $"Up to {peak} messages in flight at once: finished in {Ms(report.Elapsed)}, versus about {oneAtATimeMs:0} ms one at a time";

        if (orderIds.Count < 2 || peak > 1)
        {
            Pass(summary);
            return true;
        }

        Fail(summary);
        return false;
    }

    private static void PrintDeadLetters(IReadOnlyList<DeadLetter> deadLetters)
    {
        Console.WriteLine();
        if (deadLetters.Count == 0)
        {
            Console.WriteLine("Dead-letter queue: empty");
            return;
        }

        Console.WriteLine($"Dead-letter queue: {deadLetters.Count} message(s), kept in original order for replay");
        foreach (var deadLetter in deadLetters.OrderBy(d => d.Message.SequenceNumber))
            Console.WriteLine($"  {deadLetter.Message}: {deadLetter.Reason}");
    }

    private static bool Overlaps(ProcessingRecord a, ProcessingRecord b) => a.Start < b.End && b.Start < a.End;

    // Sweep over start (+1) and end (-1) events. When times are equal, ends sort before starts, so
    // back-to-back messages do not count as overlapping.
    private static int PeakConcurrency(IEnumerable<ProcessingRecord> processed) =>
        processed
            .SelectMany(r => new[] { (At: r.Start, Delta: 1), (At: r.End, Delta: -1) })
            .OrderBy(e => e.At)
            .ThenBy(e => e.Delta)
            .Aggregate((Current: 0, Peak: 0), (s, e) => (s.Current + e.Delta, Math.Max(s.Peak, s.Current + e.Delta)))
            .Peak;

    private static string Bar(ProcessingRecord r, double totalMs)
    {
        if (r.Outcome == ProcessingOutcome.Parked)
            return new string(' ', ChartWidth);

        var from = Math.Min(Column(r.Start, totalMs), ChartWidth - 1);
        var to = Math.Max(from + 1, Column(r.End, totalMs));
        var fill = r.Outcome == ProcessingOutcome.Succeeded ? '█' : '▒';
        return new string(' ', from) + new string(fill, to - from) + new string(' ', ChartWidth - to);
    }

    private static int Column(TimeSpan t, double totalMs) =>
        Math.Clamp((int)Math.Round(t.TotalMilliseconds / totalMs * ChartWidth), 0, ChartWidth);

    private static string Ms(TimeSpan t) => $"{t.TotalMilliseconds:0} ms";

    // Back-to-back messages on one worker are often less than 1 ms apart, so show the fraction.
    private static string PreciseMs(TimeSpan t) => $"{t.TotalMilliseconds:0.0} ms";

    private static void Pass(string text) => WriteColored("  ✓ " + text, ConsoleColor.Green);

    private static void Fail(string text) => WriteColored("  ✗ " + text, ConsoleColor.Red);

    private static void WriteColored(string text, ConsoleColor color)
    {
        Console.ForegroundColor = color;
        Console.WriteLine(text);
        Console.ResetColor();
    }
}
