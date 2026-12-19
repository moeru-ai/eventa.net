using System.Runtime.CompilerServices;

using Eventa.Protocol.Invoke;

namespace Eventa.Tests;

public sealed class InvokeRegistrationLifecycleTests
{
    private const string InvokeContentType = "application/vnd.eventa.runtime-value; protocol=invoke";

    private static int s_staticUnaryCalls;
    private static int s_staticStreamCalls;

    [Fact]
    public async Task DuplicateRegistration_WithSeparateDelegatesToSameStaticMethod_InvokesOnce()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> unaryDef = new("dup-static-unary");
        InvokeEventDefinition<int, int> streamDef = new("dup-static-stream");

        Interlocked.Exchange(ref s_staticUnaryCalls, 0);
        Interlocked.Exchange(ref s_staticStreamCalls, 0);

        Func<int, CancellationToken, Task<int>> unaryA = new(StaticUnaryHandler);
        Func<int, CancellationToken, Task<int>> unaryB = new(StaticUnaryHandler);
        Assert.False(ReferenceEquals(unaryA, unaryB));
        Assert.Equal(unaryA, unaryB);

        Func<int, CancellationToken, IAsyncEnumerable<int>> streamA = new(StaticStreamHandler);
        Func<int, CancellationToken, IAsyncEnumerable<int>> streamB = new(StaticStreamHandler);
        Assert.False(ReferenceEquals(streamA, streamB));
        Assert.Equal(streamA, streamB);

        using var u1 = context.RegisterInvokeHandler(unaryDef, unaryA);
        using var u2 = context.RegisterInvokeHandler(unaryDef, unaryB);
        using var s1 = context.RegisterStreamHandler(streamDef, streamA);
        using var s2 = context.RegisterStreamHandler(streamDef, streamB);

        var unaryResult = await context
            .CreateInvokeClient(unaryDef)
            .InvokeAsync(5, TestContext.Current.CancellationToken);
        List<int> streamResults = [];
        await foreach (
            var value in context
                .CreateStreamClient(streamDef)
                .InvokeAsync(5, TestContext.Current.CancellationToken)
        )
        {
            streamResults.Add(value);
        }

        Assert.Equal(10, unaryResult);
        Assert.Equal(1, Volatile.Read(ref s_staticUnaryCalls));
        Assert.Equal([5], streamResults);
        Assert.Equal(1, Volatile.Read(ref s_staticStreamCalls));
    }

    [Fact]
    public async Task DuplicateRegistration_WithSameTargetInstanceMethod_Deduplicates_WhileDifferentTargetsRemainDistinct()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> def1 = new("shared-tag");
        // Separate InvokeEventDefinition instance with the same tag -> same SendId.
        InvokeEventDefinition<string, string> def2 = new("shared-tag");

        CountingHandler targetA = new("A");
        CountingHandler targetB = new("B");

        Func<string, CancellationToken, Task<string>> d1 = targetA.HandleAsync;
        Func<string, CancellationToken, Task<string>> d2 = targetA.HandleAsync;
        Func<string, CancellationToken, Task<string>> d3 = targetB.HandleAsync;

        Assert.False(ReferenceEquals(d1, d2));
        Assert.Equal(d1, d2);
        Assert.NotEqual(d1, d3);

        using var reg1 = context.RegisterInvokeHandler(def1, d1);
        using var reg2 = context.RegisterInvokeHandler(def2, d2);
        using var reg3 = context.RegisterInvokeHandler(def1, d3);

        await context.CreateInvokeClient(def1).InvokeAsync("ping", TestContext.Current.CancellationToken);
        await Task.Delay(50, TestContext.Current.CancellationToken);

        Assert.Equal(1, targetA.Calls);
        Assert.Equal(1, targetB.Calls);
    }

    [Fact]
    public async Task RegistrationIdentity_IsScopedToContextAndSendId()
    {
        using EventContext contextA = new();
        using EventContext contextB = new();
        InvokeEventDefinition<string, string> def1 = new("scope-op-1");
        InvokeEventDefinition<string, string> def2 = new("scope-op-2");
        CountingHandler shared = new("shared");

        using var a1 = contextA.RegisterInvokeHandler(def1, shared.HandleAsync);
        using var a2 = contextA.RegisterInvokeHandler(def2, shared.HandleAsync);
        using var b1 = contextB.RegisterInvokeHandler(def1, shared.HandleAsync);

        Assert.Equal("shared:1", await contextA.CreateInvokeClient(def1).InvokeAsync("1", TestContext.Current.CancellationToken));
        Assert.Equal("shared:2", await contextA.CreateInvokeClient(def2).InvokeAsync("2", TestContext.Current.CancellationToken));
        Assert.Equal("shared:3", await contextB.CreateInvokeClient(def1).InvokeAsync("3", TestContext.Current.CancellationToken));
        Assert.Equal(3, shared.Calls);
    }

    [Fact]
    public async Task DuplicateRegistrationGenerations_StaleDisposerDoesNotAffectReRegisteredGeneration_EvenWithSiblingHandler()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> definition = new("gen-stale-disposer");
        CountingHandler primary = new("primary");
        CountingHandler sibling = new("sibling");

        // Keep a sibling distinct handler registered across retirement and re-registration.
        using var siblingReg = context.RegisterInvokeHandler(definition, sibling.HandleAsync);

        var gen1DisposerA = context.RegisterInvokeHandler(definition, primary.HandleAsync);
        var gen1DisposerB = context.RegisterInvokeHandler(definition, primary.HandleAsync);

        // Disposing either disposer retires generation #1; repeated disposal is idempotent.
        gen1DisposerA.Dispose();
        gen1DisposerA.Dispose();

        // Re-register equal delegate -> generation #2.
        using var gen2Disposer = context.RegisterInvokeHandler(definition, primary.HandleAsync);

        // Stale disposer from generation #1 must be a safe no-op and must not affect generation #2.
        gen1DisposerB.Dispose();
        gen1DisposerB.Dispose();

        await context.CreateInvokeClient(definition).InvokeAsync("hello", TestContext.Current.CancellationToken);
        await Task.Delay(50, TestContext.Current.CancellationToken);

        Assert.Equal(1, primary.Calls);
        Assert.Equal(1, sibling.Calls);
    }

    [Fact]
    public async Task RetiredRegistration_ContinuesMaterializedRequestStream_RejectsNewIds_AndStillReceivesAbortAndContextDeath()
    {
        // Case 1: Active request stream continues receiving chunks and stream-end after disposal,
        // while a newly encountered invokeId after disposal is not materialized.
        using (EventContext context = new())
        {
            InvokeEventDefinition<int, int> definition = new("retired-stream-continuation");
            const string existingId = "inv-existing";
            const string postDisposeId = "inv-after-dispose";
            TaskCompletionSource<int> existingResponse = new(TaskCreationOptions.RunContinuationsAsynchronously);
            var handlerStarts = 0;

            using var receiveSub = context.Subscribe(
                definition.GetReceiveId(existingId),
                delivery =>
                {
                    if (delivery.eventa.body is ReceiveBody body && body.Content is int sum)
                    {
                        existingResponse.TrySetResult(sum);
                    }

                    return Task.CompletedTask;
                }
            );

            var registration = context.RegisterInvokeHandler(
                definition,
                async (IAsyncEnumerable<int> request, CancellationToken ct) =>
                {
                    Interlocked.Increment(ref handlerStarts);
                    var sum = 0;
                    await foreach (var value in request.WithCancellation(ct))
                    {
                        sum += value;
                    }

                    return sum;
                }
            );

            // Materialize existingId BEFORE disposal.
            await context.EmitAsync(
                InvokeContentType,
                new EventMessage(definition.SendId, new SendBody(existingId, 10, IsReqStream: true))
            );

            // Dispose registration without cancelling existingId.
            registration.Dispose();

            // New ID arriving after disposal must NOT be materialized.
            await context.EmitAsync(
                InvokeContentType,
                new EventMessage(definition.SendId, new SendBody(postDisposeId, 99, IsReqStream: true))
            );
            await context.EmitAsync(
                InvokeContentType,
                new EventMessage(definition.SendStreamEndId, new StreamEndBody(postDisposeId))
            );

            // Continuation chunk + terminal for existingId must still reach the original state.
            await context.EmitAsync(
                InvokeContentType,
                new EventMessage(definition.SendId, new SendBody(existingId, 20, IsReqStream: true))
            );
            await context.EmitAsync(
                InvokeContentType,
                new EventMessage(definition.SendStreamEndId, new StreamEndBody(existingId))
            );

            var result = await existingResponse.Task.WaitAsync(
                TimeSpan.FromSeconds(5),
                TestContext.Current.CancellationToken
            );
            await Task.Delay(50, TestContext.Current.CancellationToken);

            Assert.Equal(30, result);
            Assert.Equal(1, Volatile.Read(ref handlerStarts));
        }

        // Case 2: Retired registration active request stream still receives send-error.
        using (EventContext context = new())
        {
            InvokeEventDefinition<string, int> definition = new("retired-stream-send-error");
            const string existingId = "inv-retired-error";
            InvalidOperationException expected = new("stream failed after retire");
            TaskCompletionSource<Exception> observedError = new(TaskCreationOptions.RunContinuationsAsynchronously);

            var registration = context.RegisterInvokeHandler(
                definition,
                async (IAsyncEnumerable<int> request, CancellationToken ct) =>
                {
                    try
                    {
                        await foreach (var _ in request.WithCancellation(ct)) { }
                    }
                    catch (Exception error)
                    {
                        observedError.TrySetResult(error);
                    }

                    return "done";
                }
            );

            await context.EmitAsync(
                InvokeContentType,
                new EventMessage(definition.SendId, new SendBody(existingId, 1, IsReqStream: true))
            );
            registration.Dispose();

            await context.EmitAsync(
                InvokeContentType,
                new EventMessage(definition.SendErrorId, new SendErrorBody(existingId, expected))
            );

            var actual = await observedError.Task.WaitAsync(
                TimeSpan.FromSeconds(5),
                TestContext.Current.CancellationToken
            );
            Assert.Same(expected, actual);
        }

        // Case 3: Retired registration active request stream still receives explicit send-abort.
        using (EventContext context = new())
        {
            InvokeEventDefinition<int, int> definition = new("retired-stream-abort");
            const string existingId = "inv-retired-abort";
            TaskCompletionSource canceled = new(TaskCreationOptions.RunContinuationsAsynchronously);

            var registration = context.RegisterInvokeHandler(
                definition,
                async (IAsyncEnumerable<int> request, CancellationToken ct) =>
                {
                    using var cancelReg = ct.Register(() => canceled.TrySetResult());
                    await foreach (var item in request.WithCancellation(ct)) { _ = item; }
                    return 0;
                }
            );

            await context.EmitAsync(
                InvokeContentType,
                new EventMessage(definition.SendId, new SendBody(existingId, 1, IsReqStream: true))
            );
            registration.Dispose();

            await context.EmitAsync(
                InvokeContentType,
                new EventMessage(definition.SendAbortId, new AbortBody(existingId, "cancel"))
            );

            await canceled.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        }

        // Case 4: Retired registration active request stream still receives Context death.
        {
            EventContext context = new();
            InvokeEventDefinition<int, int> definition = new("retired-stream-context-death");
            const string existingId = "inv-retired-death";
            TaskCompletionSource tokenCanceled = new(TaskCreationOptions.RunContinuationsAsynchronously);
            TaskCompletionSource<Exception> streamTerminated = new(TaskCreationOptions.RunContinuationsAsynchronously);

            var registration = context.RegisterInvokeHandler(
                definition,
                async (IAsyncEnumerable<int> request, CancellationToken ct) =>
                {
                    using var cancelReg = ct.Register(() => tokenCanceled.TrySetResult());
                    try
                    {
                        await foreach (var item in request) { _ = item; }
                    }
                    catch (Exception error)
                    {
                        streamTerminated.TrySetResult(error);
                        throw;
                    }

                    return 0;
                }
            );

            await context.EmitAsync(
                InvokeContentType,
                new EventMessage(definition.SendId, new SendBody(existingId, 1, IsReqStream: true))
            );
            registration.Dispose();

            context.Dispose();

            await tokenCanceled.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            var error = await streamTerminated.Task.WaitAsync(
                TimeSpan.FromSeconds(5),
                TestContext.Current.CancellationToken
            );
            Assert.IsAssignableFrom<OperationCanceledException>(error);
        }
    }

    [Fact]
    public async Task OverlappingRetiredAndNewGenerations_KeepExistingIdInOldState_AdmitNewIdInNewGen_AndAllowDistinctResponder()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, int> definition = new("overlapping-generations");
        const string oldId = "inv-old";
        const string newId = "inv-new";

        var equalHandlerMaterializations = 0;
        var distinctHandlerMaterializations = 0;
        List<string> oldIdResponses = [];
        List<string> newIdResponses = [];
        Lock responseSync = new();
        TaskCompletionSource oldBothResponded = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource newBothResponded = new(TaskCreationOptions.RunContinuationsAsynchronously);

        async Task<string> EqualHandler(IAsyncEnumerable<int> request, CancellationToken ct)
        {
            var instance = Interlocked.Increment(ref equalHandlerMaterializations);
            var sum = 0;
            await foreach (var value in request.WithCancellation(ct))
            {
                sum += value;
            }

            return $"equal#{instance}:{sum}";
        }

        async Task<string> DistinctHandler(IAsyncEnumerable<int> request, CancellationToken ct)
        {
            var instance = Interlocked.Increment(ref distinctHandlerMaterializations);
            var sum = 0;
            await foreach (var value in request.WithCancellation(ct))
            {
                sum += value;
            }

            return $"distinct#{instance}:{sum}";
        }

        using var oldReceiveSub = context.Subscribe(
            definition.GetReceiveId(oldId),
            delivery =>
            {
                if (delivery.eventa.body is ReceiveBody body && body.Content is string text)
                {
                    lock (responseSync)
                    {
                        oldIdResponses.Add(text);
                        if (oldIdResponses.Count == 2)
                        {
                            oldBothResponded.TrySetResult();
                        }
                    }
                }

                return Task.CompletedTask;
            }
        );
        using var newReceiveSub = context.Subscribe(
            definition.GetReceiveId(newId),
            delivery =>
            {
                if (delivery.eventa.body is ReceiveBody body && body.Content is string text)
                {
                    lock (responseSync)
                    {
                        newIdResponses.Add(text);
                        if (newIdResponses.Count == 2)
                        {
                            newBothResponded.TrySetResult();
                        }
                    }
                }

                return Task.CompletedTask;
            }
        );

        // Register gen1 of EqualHandler and a distinct responder.
        var gen1 = context.RegisterInvokeHandler(definition, EqualHandler);
        using var distinctReg = context.RegisterInvokeHandler(definition, DistinctHandler);

        // Materialize oldId in gen1 (and in DistinctHandler).
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendId, new SendBody(oldId, 1, IsReqStream: true))
        );

        // Retire gen1 while oldId is still active, then immediately re-register EqualHandler as gen2.
        gen1.Dispose();
        using var gen2 = context.RegisterInvokeHandler(definition, EqualHandler);

        // Continuation chunk and terminal for oldId must go ONLY to gen1's original state (plus DistinctHandler).
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendId, new SendBody(oldId, 2, IsReqStream: true))
        );
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendStreamEndId, new StreamEndBody(oldId))
        );

        // Previously unseen newId must enter gen2 (and DistinctHandler).
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendId, new SendBody(newId, 10, IsReqStream: true))
        );
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendStreamEndId, new StreamEndBody(newId))
        );

        await oldBothResponded.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await newBothResponded.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await Task.Delay(50, TestContext.Current.CancellationToken);

        // EqualHandler must have materialized exactly twice (once for oldId in gen1, once for newId in gen2).
        Assert.Equal(2, Volatile.Read(ref equalHandlerMaterializations));
        Assert.Equal(2, Volatile.Read(ref distinctHandlerMaterializations));

        lock (responseSync)
        {
            Assert.Equal(2, oldIdResponses.Count);
            Assert.Contains("equal#1:3", oldIdResponses);
            Assert.Contains("distinct#1:3", oldIdResponses);

            Assert.Equal(2, newIdResponses.Count);
            Assert.Contains("equal#2:10", newIdResponses);
            Assert.Contains("distinct#2:10", newIdResponses);
        }
    }

    private static Task<int> StaticUnaryHandler(int value, CancellationToken _)
    {
        Interlocked.Increment(ref s_staticUnaryCalls);
        return Task.FromResult(value * 2);
    }

    private static async IAsyncEnumerable<int> StaticStreamHandler(
        int value,
        [EnumeratorCancellation] CancellationToken _
    )
    {
        Interlocked.Increment(ref s_staticStreamCalls);
        await Task.Yield();
        yield return value;
    }

    private sealed class CountingHandler(string name)
    {
        private int _calls;

        public int Calls => Volatile.Read(ref _calls);

        public Task<string> HandleAsync(string request, CancellationToken _)
        {
            Interlocked.Increment(ref _calls);
            return Task.FromResult($"{name}:{request}");
        }
    }
}
