using System.Diagnostics;

namespace OrderMessageDispatcher;

/// <summary>
/// Thread-safe console output. Every line starts with the time since the run began, so you can
/// see how the workers interleave. With tracing on (<c>--trace</c>), every line also shows the
/// thread that wrote it, and <see cref="Trace"/> lines show each task pausing and resuming.
/// </summary>
public sealed class ConsoleLog(bool traceEnabled = false)
{
    private readonly Stopwatch _clock = Stopwatch.StartNew();
    private readonly object _gate = new();

    public TimeSpan Elapsed => _clock.Elapsed;

    public void Write(string source, string text, ConsoleColor color = ConsoleColor.Gray) =>
        WriteLine(source, text, color);

    /// <summary>Detail about tasks pausing and resuming. Printed only when tracing is on.</summary>
    public void Trace(string source, string text)
    {
        if (traceEnabled)
            WriteLine(source, "· " + text, ConsoleColor.DarkGray);
    }

    private void WriteLine(string source, string text, ConsoleColor color)
    {
        // Read on the calling thread, so the log shows which thread-pool thread is running the code
        // at this moment. The same worker often shows up on different threads.
        var thread = traceEnabled ? $"[thread {Environment.CurrentManagedThreadId,2}] " : "";

        // Console.WriteLine is thread-safe by itself, but "set colour, write, reset colour" is three
        // calls that must not interleave between workers. The lock covers only synchronous work and
        // is never held across an await, so it cannot deadlock.
        lock (_gate)
        {
            Console.ForegroundColor = color;
            Console.WriteLine($"[{_clock.Elapsed.TotalMilliseconds,5:0} ms] {source,-10} {thread}{text}");
            Console.ResetColor();
        }
    }
}
