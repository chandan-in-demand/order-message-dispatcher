using System.Text;
using System.Threading.Channels;
using OrderMessageDispatcher;

// The Asynchronous Race Condition: an order message dispatcher.
//
// Runs the required input through the MessageDispatcher (3 parallel workers), then runs it again with
// injected failures to show what happens when a "Create" fails. The reasoning behind the design is in
// the comments at the top of MessageDispatcher.cs.
//
// Exit code: 0 if every ordering/parallelism check passed, 1 if any failed, 130 if cancelled (Ctrl+C).
//
// `dotnet run -- --trace` also prints the thread behind every line, and a line each time a worker or
// the dispatcher pauses at an await and later resumes.

Console.OutputEncoding = Encoding.UTF8;

var trace = args.Contains("--trace");

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true; // shut down gracefully instead of killing the process mid-message
    cts.Cancel();
};

// The delayed batch from the problem statement, in this exact queue order.
(int OrderId, OrderEvent Event)[] batch =
[
    (1, OrderEvent.Create),
    (2, OrderEvent.Create),
    (1, OrderEvent.Cancel), // must not be processed before Order 1 Create finishes
    (3, OrderEvent.Create),
    (2, OrderEvent.Update),
];

try
{
    var allChecksPassed = await RunScenarioAsync(
        "SCENARIO 1: required input. Order 1 Cancel must wait for Order 1 Create.",
        batch,
        trace,
        cts.Token);

    allChecksPassed &= await RunScenarioAsync(
        "SCENARIO 2: what happens if a Create fails?",
        batch,
        trace,
        cts.Token,
        failures: new Dictionary<(int OrderId, OrderEvent Event), int>
        {
            [(2, OrderEvent.Create)] = 1,            // transient: fails once, then the retry succeeds
            [(1, OrderEvent.Create)] = int.MaxValue, // persistent: every attempt fails
        });

    return allChecksPassed ? 0 : 1;
}
catch (OperationCanceledException) when (cts.IsCancellationRequested)
{
    Console.WriteLine("Cancelled.");
    return 130;
}

static async Task<bool> RunScenarioAsync(
    string title,
    IEnumerable<(int OrderId, OrderEvent Event)> batch,
    bool trace,
    CancellationToken cancellationToken,
    IReadOnlyDictionary<(int OrderId, OrderEvent Event), int>? failures = null)
{
    Console.WriteLine();
    Console.WriteLine(new string('=', 100));
    Console.WriteLine(title);
    Console.WriteLine(new string('=', 100));

    // The simulated message bus: an in-memory channel holding the delayed batch. The sequence number
    // stands in for the broker's delivery order.
    var queue = Channel.CreateUnbounded<OrderMessage>();
    var sequence = 0;
    foreach (var (orderId, orderEvent) in batch)
        queue.Writer.TryWrite(new OrderMessage(++sequence, orderId, orderEvent));
    queue.Writer.Complete();

    var log = new ConsoleLog(trace);
    var inventory = new LegacyInventorySystem(failures);
    var dispatcher = new MessageDispatcher(inventory.ApplyAsync, new DispatcherOptions { WorkerCount = 3 }, log);

    var report = await dispatcher.RunAsync(queue.Reader, cancellationToken);
    return ReportPrinter.Print(report);
}
