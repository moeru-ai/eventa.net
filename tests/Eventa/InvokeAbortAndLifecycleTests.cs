using Eventa.Internal.Invoke;
using Eventa.Protocol.Invoke;

namespace Eventa.Tests;

public sealed class InvokeAbortAndLifecycleTests
{
    private const string InvokeContentType = "application/vnd.eventa.runtime-value; protocol=invoke";

    [Fact]
    public void AbortTracker_DefaultCapacityIs1024_AndEvictsOldestEntryOnOverflow()
    {
        Assert.Equal(1_024, AbortTracker.DefaultCapacity);

        AbortTracker tracker = new();
        for (var index = 0; index < AbortTracker.DefaultCapacity; index++)
        {
            tracker.Record($"inv-{index}");
        }

        Assert.Equal(1_024, tracker.Count);
        Assert.True(tracker.Contains("inv-0"));
        Assert.True(tracker.Contains("inv-1023"));

        // Recording a duplicate must neither consume capacity nor evict the oldest entry.
        tracker.Record("inv-500");
        Assert.Equal(1_024, tracker.Count);
        Assert.True(tracker.Contains("inv-0"));

        // Recording the 1,025th distinct ID must evict the oldest entry ("inv-0").
        tracker.Record("inv-1024");
        Assert.Equal(1_024, tracker.Count);
        Assert.False(tracker.Contains("inv-0"));
        Assert.True(tracker.Contains("inv-1"));
        Assert.True(tracker.Contains("inv-1024"));
    }

    [Fact]
    public async Task EarlyAbort_UnaryHandler_SuppressesLaterRequestAndEmitsNoResponse()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("early-abort-unary");
        const string invokeId = "inv-early-unary";
        var handlerCalls = 0;
        var responseCount = 0;

        using var receiveSub = context.Subscribe(
            definition.GetReceiveId(invokeId),
            _ =>
            {
                Interlocked.Increment(ref responseCount);
                return Task.CompletedTask;
            }
        );
        using var handler = context.RegisterInvokeHandler(
            definition,
            (int value, CancellationToken _) =>
            {
                Interlocked.Increment(ref handlerCalls);
                return Task.FromResult(value * 2);
            }
        );

        // Abort arrives BEFORE the request.
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendAbortId, new AbortBody(invokeId, "early"))
        );

        // Later request and duplicate request for the same ID are suppressed.
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendId, new SendBody(invokeId, 21))
        );
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendId, new SendBody(invokeId, 22))
        );

        await Task.Delay(50, TestContext.Current.CancellationToken);

        Assert.True(Volatile.Read(ref handlerCalls) <= 1);
        Assert.Equal(0, Volatile.Read(ref responseCount));
    }

    [Fact]
    public async Task EarlyAbort_RequestStreamHandler_SuppressesSubsequentChunksAndTerminals()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("early-abort-stream");
        const string invokeId = "inv-early-stream";
        var handlerCalls = 0;
        var responseCount = 0;

        using var receiveSub = context.Subscribe(
            definition.GetReceiveId(invokeId),
            _ =>
            {
                Interlocked.Increment(ref responseCount);
                return Task.CompletedTask;
            }
        );
        using var handler = context.RegisterInvokeHandler(
            definition,
            async (IAsyncEnumerable<int> request, CancellationToken ct) =>
            {
                Interlocked.Increment(ref handlerCalls);
                var sum = 0;
                await foreach (var value in request.WithCancellation(ct))
                {
                    sum += value;
                }

                return sum;
            }
        );

        // Abort arrives first, then chunks and stream-end arrive later.
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendAbortId, new AbortBody(invokeId))
        );
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendId, new SendBody(invokeId, 1, IsReqStream: true))
        );
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendId, new SendBody(invokeId, 2, IsReqStream: true))
        );
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendStreamEndId, new StreamEndBody(invokeId))
        );

        await Task.Delay(50, TestContext.Current.CancellationToken);

        Assert.True(Volatile.Read(ref handlerCalls) <= 1);
        Assert.Equal(0, Volatile.Read(ref responseCount));
    }

    [Fact]
    public async Task AbortOvertakingActiveRequestStream_SuppressesLateFramesAfterHandlerExits()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("abort-overtaking-late-frames");
        const string invokeId = "inv-overtake";
        var handlerStarts = 0;
        TaskCompletionSource handlerExited = new(TaskCreationOptions.RunContinuationsAsynchronously);

        using var handler = context.RegisterInvokeHandler(
            definition,
            async (IAsyncEnumerable<int> request, CancellationToken ct) =>
            {
                Interlocked.Increment(ref handlerStarts);
                try
                {
                    await foreach (var _ in request.WithCancellation(ct)) { }
                }
                finally
                {
                    handlerExited.TrySetResult();
                }

                return 0;
            }
        );

        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendId, new SendBody(invokeId, 1, IsReqStream: true))
        );
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendAbortId, new AbortBody(invokeId))
        );
        await handlerExited.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        // Late chunk and stream-end arriving after active state cleanup must NOT start a second invocation.
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendId, new SendBody(invokeId, 2, IsReqStream: true))
        );
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendStreamEndId, new StreamEndBody(invokeId))
        );

        await Task.Delay(50, TestContext.Current.CancellationToken);
        Assert.Equal(1, Volatile.Read(ref handlerStarts));
    }

    [Fact]
    public async Task EarlyAbortTombstone_EvictsOldestRecordAfter1024Entries_AndPermitsEvictedId()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("tombstone-capacity-1024");
        const int capacity = AbortTracker.DefaultCapacity;

        using var handler = context.RegisterInvokeHandler(
            definition,
            static (int value, CancellationToken _) => Task.FromResult(value * 10)
        );

        // Fill all 1,024 tombstone slots.
        for (var index = 0; index < capacity; index++)
        {
            await context.EmitAsync(
                InvokeContentType,
                new EventMessage(definition.SendAbortId, new AbortBody($"aborted-{index}"))
            );
        }

        // One more abort evicts "aborted-0" while retaining "aborted-1".."aborted-1024".
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendAbortId, new AbortBody($"aborted-{capacity}"))
        );

        TaskCompletionSource<int> evictedResponse = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource<int> retainedResponse = new(TaskCreationOptions.RunContinuationsAsynchronously);

        using var evictedSub = context.Subscribe(
            definition.GetReceiveId("aborted-0"),
            delivery =>
            {
                if (delivery.eventa.body is ReceiveBody body && body.Content is int result)
                {
                    evictedResponse.TrySetResult(result);
                }

                return Task.CompletedTask;
            }
        );
        using var retainedSub = context.Subscribe(
            definition.GetReceiveId("aborted-1"),
            delivery =>
            {
                if (delivery.eventa.body is ReceiveBody body && body.Content is int result)
                {
                    retainedResponse.TrySetResult(result);
                }

                return Task.CompletedTask;
            }
        );

        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendId, new SendBody("aborted-0", 7))
        );
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendId, new SendBody("aborted-1", 8))
        );

        var actual = await evictedResponse.Task.WaitAsync(
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken
        );
        await Task.Delay(50, TestContext.Current.CancellationToken);

        Assert.Equal(70, actual);
        Assert.False(retainedResponse.Task.IsCompleted);
    }

    [Fact]
    public async Task EarlyAbortPerHandler_DoesNotBlockDistinctRespondersRegisteredIndependently()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> definition = new("early-abort-distinct-responders");
        const string invokeId = "inv-distinct-abort";
        var firstCalls = 0;
        TaskCompletionSource<string> secondResponse = new(TaskCreationOptions.RunContinuationsAsynchronously);

        using var first = context.RegisterInvokeHandler(
            definition,
            (string request, CancellationToken _) =>
            {
                Interlocked.Increment(ref firstCalls);
                return Task.FromResult($"first:{request}");
            }
        );

        // Early abort arrives while only the first handler is registered.
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendAbortId, new AbortBody(invokeId))
        );

        // A distinct second handler registers afterward and has its own independent per-handler tracker.
        using var second = context.RegisterInvokeHandler(
            definition,
            static (string request, CancellationToken _) => Task.FromResult($"second:{request}")
        );
        using var receiveSub = context.Subscribe(
            definition.GetReceiveId(invokeId),
            delivery =>
            {
                if (delivery.eventa.body is ReceiveBody body && body.Content is string text)
                {
                    secondResponse.TrySetResult(text);
                }

                return Task.CompletedTask;
            }
        );

        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendId, new SendBody(invokeId, "go"))
        );

        var result = await secondResponse.Task.WaitAsync(
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken
        );
        Assert.Equal("second:go", result);
        Assert.Equal(0, Volatile.Read(ref firstCalls));
    }

    [Fact]
    public async Task ContextDeath_CancelsActiveUnaryAndRequestStreamHandlers_AndTerminatesRequestStreamWithoutAbortFrame()
    {
        EventContext context = new();
        InvokeEventDefinition<string, string> unaryDef = new("context-death-unary-handler");
        InvokeEventDefinition<int, int> streamDef = new("context-death-stream-handler");
        TaskCompletionSource unaryStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource unaryCanceled = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource streamStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource streamTokenCanceled = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource<Exception> requestStreamError = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var abortFrames = 0;

        using var abortWatcher1 = context.Subscribe(
            unaryDef.SendAbortId,
            _ =>
            {
                Interlocked.Increment(ref abortFrames);
                return Task.CompletedTask;
            }
        );
        using var abortWatcher2 = context.Subscribe(
            streamDef.SendAbortId,
            _ =>
            {
                Interlocked.Increment(ref abortFrames);
                return Task.CompletedTask;
            }
        );

        using var unaryHandler = context.RegisterInvokeHandler(
            unaryDef,
            async (string _, CancellationToken ct) =>
            {
                using var reg = ct.Register(() => unaryCanceled.TrySetResult());
                unaryStarted.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, ct);
                return "done";
            }
        );
        using var streamHandler = context.RegisterInvokeHandler(
            streamDef,
            async (IAsyncEnumerable<int> request, CancellationToken ct) =>
            {
                using var reg = ct.Register(() => streamTokenCanceled.TrySetResult());
                streamStarted.TrySetResult();
                try
                {
                    // Intentionally iterate WITHOUT .WithCancellation(ct) to verify the request stream
                    // itself is terminated by Context death.
                    await foreach (var _ in request) { }
                }
                catch (Exception error)
                {
                    requestStreamError.TrySetResult(error);
                    throw;
                }

                return 0;
            }
        );

        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(unaryDef.SendId, new SendBody("inv-u", "work"))
        );
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(streamDef.SendId, new SendBody("inv-s", 1, IsReqStream: true))
        );

        await unaryStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await streamStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        context.Dispose();

        await unaryCanceled.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await streamTokenCanceled.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        var streamError = await requestStreamError.Task.WaitAsync(
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken
        );

        Assert.IsAssignableFrom<OperationCanceledException>(streamError);
        Assert.Equal(0, Volatile.Read(ref abortFrames));
    }
}
