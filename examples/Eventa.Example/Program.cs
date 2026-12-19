using System.Runtime.CompilerServices;

using Eventa;
using EventaExample.Consumers;
using EventaExample.Contracts;
using EventaExample.Producers;

using Microsoft.Extensions.DependencyInjection;

namespace EventaExample;

internal static class Program
{
    private const string RuntimeContentType = "application/vnd.eventa.runtime-value; model=clr";

    private static async Task Main()
    {
        Console.WriteLine("Eventa C# examples");
        Console.WriteLine("Demonstrating Delivery routing, forwarding, and Invoke P0 flows.");

        await RunBasicEvents();
        await RunCrossNamespaceEvents();
        await RunAotFriendlyDependencyInjection();
        await RunUnaryInvoke();
        await RunServerStreaming();
        await RunStreamingVariants();
        await RunCancellationAndContextDeath();
        await RunDeliveryForwarding();

        Console.WriteLine();
        Console.WriteLine("Examples completed.");
    }

    private static async Task RunBasicEvents()
    {
        WriteSection("1. Events: define, subscribe, emit");

        using EventContext context = new();
        EventDefinition<MovePayload> moved = new("example:move");

        using var subscription = context.Subscribe(
            moved.Id,
            delivery =>
            {
                if (delivery.eventa.body is MovePayload payload)
                {
                    WriteLine("received move", $"{payload.X},{payload.Y}");
                }

                return Task.CompletedTask;
            }
        );

        await context.EmitAsync(RuntimeContentType, new EventMessage(moved.Id, new MovePayload(10, 20)));
    }

    private static async Task RunCrossNamespaceEvents()
    {
        WriteSection("2. Events across files and namespaces");

        using EventContext context = new();
        InventoryProjection projection = new(context);
        using var subscription = projection.Start();

        InventoryService inventory = new(context);
        await inventory.AdjustStockAsync("SKU-123", 5);
        await inventory.AdjustStockAsync("SKU-123", -2);

        WriteLine("shared event id", InventoryEvents.StockAdjusted.Id);
        WriteLines("inventory projection", projection.Changes);
    }

    private static async Task RunAotFriendlyDependencyInjection()
    {
        WriteSection("3. AOT-friendly dependency injection");

        ServiceCollection services = new();

        services.AddSingleton<IEventContext>(_ => new EventContext());
        services.AddSingleton<InventoryProjection>();
        services.AddSingleton<InventoryService>();

        using var provider = services.BuildServiceProvider(
            new ServiceProviderOptions { ValidateOnBuild = true, ValidateScopes = true }
        );
        var projection = provider.GetRequiredService<InventoryProjection>();
        using var subscription = projection.Start();
        var inventory = provider.GetRequiredService<InventoryService>();

        await inventory.AdjustStockAsync("SKU-AOT", 7);
        await inventory.AdjustStockAsync("SKU-AOT", -1);

        WriteLines("di projection", projection.Changes);
    }

    private static async Task RunUnaryInvoke()
    {
        WriteSection("4. Invoke: request -> response");

        using EventContext context = new();
        InvokeEventDefinition<EchoResponse, EchoRequest> echo = new("example:rpc:echo");

        using var handler = context.RegisterInvokeHandler(
            echo,
            static (EchoRequest request, CancellationToken _) =>
                Task.FromResult(new EchoResponse(request.Input.ToUpperInvariant()))
        );

        var client = context.CreateInvokeClient(echo);
        var result = await client.InvokeAsync(new EchoRequest("eventa"));

        WriteLine("echo result", result.Output);
    }

    private static async Task RunServerStreaming()
    {
        WriteSection("5. Stream invoke: request -> many responses");

        using EventContext context = new();
        InvokeEventDefinition<SyncUpdate, SyncRequest> sync = new("example:rpc:sync");

        using var handler = context.RegisterStreamHandler(
            sync,
            static (SyncRequest request, CancellationToken cancellationToken) => SyncJob(request, cancellationToken)
        );

        var client = context.CreateStreamClient(sync);
        var updates = await CollectAsync(client.InvokeAsync(new SyncRequest("import", 3)));

        WriteLines("sync updates", updates.Select(Describe));
    }

    private static async Task RunStreamingVariants()
    {
        WriteSection("6. Streaming variants");

        var routeSummary = await RecordRoute();
        var routeChat = await RouteChat();
        var callbackUpdates = await CallbackStyleStream();

        WriteLine("client stream -> unary", $"{routeSummary.Points} points, distance {routeSummary.Distance}");
        WriteLines("bidirectional stream", routeChat.Select(static note => note.Message));
        WriteLines("callback stream handler", callbackUpdates.Select(Describe));
    }

    private static async Task<RouteSummary> RecordRoute()
    {
        using EventContext context = new();
        InvokeEventDefinition<RouteSummary, RoutePoint> recordRoute = new("example:rpc:record-route");

        using var handler = context.RegisterInvokeHandler(
            recordRoute,
            static async (IAsyncEnumerable<RoutePoint> points, CancellationToken cancellationToken) =>
            {
                var count = 0;
                var distance = 0;

                await foreach (var point in points.WithCancellation(cancellationToken))
                {
                    count++;
                    distance += Math.Abs(point.X) + Math.Abs(point.Y);
                }

                return new RouteSummary(count, distance);
            }
        );

        var client = context.CreateInvokeClient(recordRoute);

        return await client.InvokeAsync(RoutePoints(new RoutePoint(1, 2), new RoutePoint(3, 4), new RoutePoint(-2, 5)));
    }

    private static async Task<List<RouteNote>> RouteChat()
    {
        using EventContext context = new();
        InvokeEventDefinition<RouteNote, RouteNote> chat = new("example:rpc:route-chat");

        using var handler = context.RegisterStreamHandler(
            chat,
            static (IAsyncEnumerable<RouteNote> request, CancellationToken cancellationToken) =>
                EchoNotes(request, cancellationToken)
        );

        var client = context.CreateStreamClient(chat);

        return await CollectAsync(client.InvokeAsync(RouteNotes(new RouteNote("hello"), new RouteNote("from stream"))));
    }

    private static async Task<List<SyncUpdate>> CallbackStyleStream()
    {
        using EventContext context = new();
        InvokeEventDefinition<SyncUpdate, SyncRequest> sync = new("example:rpc:callback-sync");

        using var handler = context.RegisterStreamHandler(
            sync,
            EventInvoke.ToStreamHandler<SyncUpdate, SyncRequest>(
                static async (request, emit, cancellationToken) =>
                {
                    await emit(new SyncProgress(0));

                    for (var step = 1; step <= request.Steps; step++)
                    {
                        cancellationToken.ThrowIfCancellationRequested();
                        await emit(new SyncProgress(step * 100 / request.Steps));
                    }

                    await emit(new SyncCompleted(request.JobId));
                }
            )
        );

        var client = context.CreateStreamClient(sync);

        return await CollectAsync(client.InvokeAsync(new SyncRequest("callback-import", 2)));
    }

    private static async Task RunCancellationAndContextDeath()
    {
        WriteSection("7. Cancellation and context death");

        var unaryCancellation = await CancelUnaryInvoke();
        var streamCancellation = await CancelStreamingInvoke();
        var contextDeath = await EndInvokeOnContextDeath();

        WriteLine("unary cancellation", unaryCancellation);
        WriteLine("stream cancellation", streamCancellation);
        WriteLine("context death", contextDeath);
    }

    private static async Task<string> CancelUnaryInvoke()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> slow = new("example:rpc:cancel-unary");
        TaskCompletionSource<bool> handlerCanceled = new(TaskCreationOptions.RunContinuationsAsynchronously);

        using var handler = context.RegisterInvokeHandler(
            slow,
            async (string _, CancellationToken cancellationToken) =>
            {
                using var registration = cancellationToken.Register(() => handlerCanceled.TrySetResult(true));
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
                return "not reached";
            }
        );

        var client = context.CreateInvokeClient(slow);
        using CancellationTokenSource cancellationSource = new();
        var pending = client.InvokeAsync("work", cancellationSource.Token);

        cancellationSource.Cancel();

        var errorMessage = await CaptureErrorMessage(() => pending);
        await handlerCanceled.Task.WaitAsync(TimeSpan.FromSeconds(2));

        return errorMessage;
    }

    private static async Task<string> CancelStreamingInvoke()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> slow = new("example:rpc:cancel-stream");
        TaskCompletionSource<bool> handlerCanceled = new(TaskCreationOptions.RunContinuationsAsynchronously);

        using var handler = context.RegisterStreamHandler(
            slow,
            (int request, CancellationToken cancellationToken) => SlowCount(request, handlerCanceled, cancellationToken)
        );

        var client = context.CreateStreamClient(slow);
        using CancellationTokenSource cancellationSource = new();
        var stream = client.InvokeAsync(3, cancellationSource.Token);

        await using var enumerator = stream.GetAsyncEnumerator();
        var sawFirstItem = await enumerator.MoveNextAsync();
        cancellationSource.Cancel();

        var errorMessage = await CaptureErrorMessage(async () =>
        {
            await enumerator.MoveNextAsync();
        });
        await handlerCanceled.Task.WaitAsync(TimeSpan.FromSeconds(2));

        return $"{(sawFirstItem ? $"first item {enumerator.Current}" : "no items")}, then {errorMessage}";
    }

    private static async Task<string> EndInvokeOnContextDeath()
    {
        EventContext context = new();
        InvokeEventDefinition<string, string> pendingWork = new("example:rpc:context-death");
        var client = context.CreateInvokeClient(pendingWork);
        var pending = client.InvokeAsync("request");

        context.Dispose();

        return await CaptureErrorMessage(() => pending.WaitAsync(TimeSpan.FromSeconds(2)));
    }

    private static async Task RunDeliveryForwarding()
    {
        WriteSection("8. Event delivery and forwarding");

        using EventContext local = new();
        using EventContext next = new();
        using var localSubscription = local.Subscribe("example:delivery", delivery =>
        {
            WriteLine("local hop budget", delivery.hopsRemaining);
            return Task.CompletedTask;
        });
        using var nextSubscription = next.Subscribe("example:delivery", delivery =>
        {
            WriteLine("next hop budget", delivery.hopsRemaining);
            return Task.CompletedTask;
        });

        var original = Delivery.Create("application/example", new EventMessage(
            "example:delivery", new MovePayload(10, 20)));
        IDeliveryTarget target = local;
        await target.AcceptAsync(original);
        await target.AcceptAsync(original);
        await next.AcceptAsync(original.Forward());
    }

    private static async IAsyncEnumerable<RoutePoint> RoutePoints(params RoutePoint[] points)
    {
        foreach (var point in points)
        {
            await Task.Yield();
            yield return point;
        }
    }

    private static async IAsyncEnumerable<RouteNote> RouteNotes(params RouteNote[] notes)
    {
        foreach (var note in notes)
        {
            await Task.Yield();
            yield return note;
        }
    }

    private static async IAsyncEnumerable<SyncUpdate> SyncJob(
        SyncRequest request,
        [EnumeratorCancellation] CancellationToken cancellationToken
    )
    {
        for (var step = 1; step <= request.Steps; step++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await Task.Yield();
            yield return new SyncProgress(step * 100 / request.Steps);
        }

        yield return new SyncCompleted(request.JobId);
    }

    private static async IAsyncEnumerable<RouteNote> EchoNotes(
        IAsyncEnumerable<RouteNote> request,
        [EnumeratorCancellation] CancellationToken cancellationToken
    )
    {
        await foreach (var note in request.WithCancellation(cancellationToken))
        {
            yield return new RouteNote($"echo: {note.Message}");
        }
    }

    private static async IAsyncEnumerable<int> SlowCount(
        int request,
        TaskCompletionSource<bool> handlerCanceled,
        [EnumeratorCancellation] CancellationToken cancellationToken
    )
    {
        using var registration = cancellationToken.Register(() => handlerCanceled.TrySetResult(true));

        yield return request;
        await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
    }

    private static async Task<List<T>> CollectAsync<T>(IAsyncEnumerable<T> source)
    {
        List<T> results = [];

        await foreach (var value in source)
        {
            results.Add(value);
        }

        return results;
    }

    private static async Task<string> CaptureErrorMessage(Func<Task> action)
    {
        try
        {
            await action();
            return "no error";
        }
        catch (Exception error)
        {
            return $"{error.GetType().Name}: {error.Message}";
        }
    }

    private static string Describe(SyncUpdate update)
    {
        return update switch
        {
            SyncProgress progress => $"progress {progress.Percent}%",
            SyncCompleted completed => $"completed {completed.JobId}",
            _ => update.ToString() ?? string.Empty,
        };
    }

    private static void WriteSection(string title)
    {
        Console.WriteLine();
        Console.WriteLine($"== {title} ==");
    }

    private static void WriteLine<T>(string label, T value)
    {
        Console.WriteLine($"{label}: {value}");
    }

    private static void WriteLines<T>(string label, IEnumerable<T> values)
    {
        Console.WriteLine($"{label}: {string.Join(", ", values)}");
    }

    private sealed record MovePayload(int X, int Y);

    private sealed record EchoRequest(string Input);

    private sealed record EchoResponse(string Output);

    private sealed record RoutePoint(int X, int Y);

    private sealed record RouteSummary(int Points, int Distance);

    private sealed record SyncRequest(string JobId, int Steps);

    private abstract record SyncUpdate;

    private sealed record SyncProgress(int Percent) : SyncUpdate;

    private sealed record SyncCompleted(string JobId) : SyncUpdate;

    private sealed record RouteNote(string Message);
}
