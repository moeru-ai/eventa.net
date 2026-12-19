using System.Runtime.CompilerServices;

using Eventa.Protocol.Invoke;

namespace Eventa.Tests;

public sealed class InvokeMultiResponderTests
{
    private const string InvokeContentType = "application/vnd.eventa.runtime-value; protocol=invoke";

    [Fact]
    public async Task UnaryMultiResponder_SecondRegisteredWinningResponseSettlesCaller_WithoutCancellingLosingResponder()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> definition = new("unary-multi-response-first");
        TaskCompletionSource releaseFirst = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource firstCompleted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstWasCanceled = false;
        var firstRuns = 0;
        var secondRuns = 0;

        // First registered responder is slow and fails later.
        using var first = context.RegisterInvokeHandler(
            definition,
            async (string _, CancellationToken ct) =>
            {
                Interlocked.Increment(ref firstRuns);
                await releaseFirst.Task.WaitAsync(TestContext.Current.CancellationToken);
                firstWasCanceled = ct.IsCancellationRequested;
                firstCompleted.TrySetResult();
                throw new InvalidOperationException("late error from first responder");
            }
        );

        // Second registered responder responds first and wins (not registration-order selection).
        using var second = context.RegisterInvokeHandler(
            definition,
            (string request, CancellationToken _) =>
            {
                Interlocked.Increment(ref secondRuns);
                return Task.FromResult($"second:{request}");
            }
        );

        var result = await context
            .CreateInvokeClient(definition)
            .InvokeAsync("hello", TestContext.Current.CancellationToken);

        Assert.Equal("second:hello", result);

        releaseFirst.TrySetResult();
        await firstCompleted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Equal(1, Volatile.Read(ref firstRuns));
        Assert.Equal(1, Volatile.Read(ref secondRuns));
        Assert.False(firstWasCanceled);
    }

    [Fact]
    public async Task UnaryMultiResponder_ErrorFirstFailsInvocation_DespiteLaterSuccessFromOtherResponder()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> definition = new("unary-multi-error-first");
        InvalidOperationException expectedError = new("first error wins");
        TaskCompletionSource releaseSecond = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource secondCompleted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondWasCanceled = false;

        using var first = context.RegisterInvokeHandler(
            definition,
            (string _, CancellationToken _) => Task.FromException<string>(expectedError)
        );
        using var second = context.RegisterInvokeHandler(
            definition,
            async (string _, CancellationToken ct) =>
            {
                await releaseSecond.Task.WaitAsync(TestContext.Current.CancellationToken);
                secondWasCanceled = ct.IsCancellationRequested;
                secondCompleted.TrySetResult();
                return "late-success";
            }
        );

        var actual = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            context.CreateInvokeClient(definition).InvokeAsync("req", TestContext.Current.CancellationToken)
        );

        Assert.Same(expectedError, actual);

        releaseSecond.TrySetResult();
        await secondCompleted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.False(secondWasCanceled);
    }

    [Fact]
    public async Task UnaryMultiResponder_IndependentDeliveryIdsAreNotSuppressedByCore()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> definition = new("unary-multi-delivery-ids");
        List<string> responseDeliveryIds = [];
        TaskCompletionSource twoResponsesObserved = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource<string> capturedInvokeId = new(TaskCreationOptions.RunContinuationsAsynchronously);

        using var sendSub = context.Subscribe(
            definition.SendId,
            delivery =>
            {
                var sendBody = Assert.IsType<SendBody>(delivery.eventa.body);
                capturedInvokeId.TrySetResult(sendBody.InvokeId);
                return Task.CompletedTask;
            }
        );

        TaskCompletionSource releaseSecond = new(TaskCreationOptions.RunContinuationsAsynchronously);
        using var first = context.RegisterInvokeHandler(
            definition,
            static (string _, CancellationToken _) => Task.FromResult("from-first")
        );
        using var second = context.RegisterInvokeHandler(
            definition,
            async (string _, CancellationToken _) =>
            {
                await releaseSecond.Task.WaitAsync(TestContext.Current.CancellationToken);
                return "from-second";
            }
        );

        // Capture dynamic receive deliveries via a raw subscriber once we know the invokeId.
        var client = context.CreateInvokeClient(definition);
        var call = client.InvokeAsync("req", TestContext.Current.CancellationToken);
        var invokeId = await capturedInvokeId.Task.WaitAsync(
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken
        );

        // Observe the second responder's emission directly (first already emitted; also emit a manual
        // pair to verify distinct deliveryIds on the same dynamic event ID).
        using var receiveObserver = context.Subscribe(
            definition.GetReceiveId(invokeId),
            delivery =>
            {
                lock (responseDeliveryIds)
                {
                    responseDeliveryIds.Add(delivery.deliveryId);
                    if (responseDeliveryIds.Count == 2)
                    {
                        twoResponsesObserved.TrySetResult();
                    }
                }

                return Task.CompletedTask;
            }
        );

        var winner = await call.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.Equal("from-first", winner);

        releaseSecond.TrySetResult();
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.GetReceiveId(invokeId), new ReceiveBody(invokeId, "extra"))
        );
        await twoResponsesObserved.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Equal(2, responseDeliveryIds.Distinct(StringComparer.Ordinal).Count());
    }

    [Fact]
    public async Task StreamingMultiResponder_InterleavesChunksInArrivalOrder_CompletesOnFirstEnd_AndDoesNotCancelOtherResponder()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> definition = new("stream-multi-interleave");
        TaskCompletionSource allowA1 = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource allowB1 = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource allowA2 = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource allowB2 = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource allowEndA = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource allowEndB = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource responderBFinished = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var responderBWasCanceled = false;

        async IAsyncEnumerable<string> ResponderA(
            string _,
            [EnumeratorCancellation] CancellationToken ct
        )
        {
            await allowA1.Task.WaitAsync(ct);
            yield return "A1";
            await allowA2.Task.WaitAsync(ct);
            yield return "A2";
            await allowEndA.Task.WaitAsync(ct);
        }

        async IAsyncEnumerable<string> ResponderB(
            string _,
            [EnumeratorCancellation] CancellationToken ct
        )
        {
            await allowB1.Task.WaitAsync(ct);
            yield return "B1";
            await allowB2.Task.WaitAsync(ct);
            yield return "B2";
            await allowEndB.Task.WaitAsync(TestContext.Current.CancellationToken);
            responderBWasCanceled = ct.IsCancellationRequested;
            responderBFinished.TrySetResult();
            yield return "B3-late";
        }

        using var a = context.RegisterStreamHandler(definition, ResponderA);
        using var b = context.RegisterStreamHandler(definition, ResponderB);

        var stream = context
            .CreateStreamClient(definition)
            .InvokeAsync("go", TestContext.Current.CancellationToken);
        await using var enumerator = stream.GetAsyncEnumerator(TestContext.Current.CancellationToken);

        // Drive exact arrival sequence: A1 -> B1 -> A2 -> B2 -> END-A -> (B3-late + END-B ignored)
        allowA1.TrySetResult();
        Assert.True(await enumerator.MoveNextAsync());
        Assert.Equal("A1", enumerator.Current);

        allowB1.TrySetResult();
        Assert.True(await enumerator.MoveNextAsync());
        Assert.Equal("B1", enumerator.Current);

        allowA2.TrySetResult();
        Assert.True(await enumerator.MoveNextAsync());
        Assert.Equal("A2", enumerator.Current);

        allowB2.TrySetResult();
        Assert.True(await enumerator.MoveNextAsync());
        Assert.Equal("B2", enumerator.Current);

        allowEndA.TrySetResult();
        Assert.False(await enumerator.MoveNextAsync());

        // Responder B was NOT canceled by Responder A's winning stream-end and finishes cleanly.
        allowEndB.TrySetResult();
        await responderBFinished.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.False(responderBWasCanceled);
    }

    [Fact]
    public async Task StreamingMultiResponder_FirstValidErrorFailsWholeStream_AndInvalidTerminalsAreIgnored()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> definition = new("stream-multi-error");
        InvalidOperationException expectedError = new("responder A failed");
        TaskCompletionSource<string> capturedInvokeId = new(TaskCreationOptions.RunContinuationsAsynchronously);

        using var sendSub = context.Subscribe(
            definition.SendId,
            delivery =>
            {
                var sendBody = Assert.IsType<SendBody>(delivery.eventa.body);
                capturedInvokeId.TrySetResult(sendBody.InvokeId);
                return Task.CompletedTask;
            }
        );

        var stream = context
            .CreateStreamClient(definition)
            .InvokeAsync("req", TestContext.Current.CancellationToken);
        await using var enumerator = stream.GetAsyncEnumerator(TestContext.Current.CancellationToken);

        var invokeId = await capturedInvokeId.Task.WaitAsync(
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken
        );

        // Invalid terminals (wrong body invokeId or missing protocol=invoke) must NOT end/fail stream.
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.GetReceiveStreamEndId(invokeId), new StreamEndBody("wrong-id"))
        );
        await context.EmitAsync(
            "application/example",
            new EventMessage(definition.GetReceiveStreamEndId(invokeId), new StreamEndBody(invokeId))
        );
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(
                definition.GetReceiveErrorId(invokeId),
                new ReceiveErrorBody("wrong-id", new ErrorContent(new InvalidOperationException("ignored")))
            )
        );

        // Valid chunk arrives after invalid terminals.
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.GetReceiveId(invokeId), new ReceiveBody(invokeId, "chunk-1"))
        );
        Assert.True(await enumerator.MoveNextAsync());
        Assert.Equal("chunk-1", enumerator.Current);

        // First valid error fails the whole stream; later chunks/end cannot alter it.
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(
                definition.GetReceiveErrorId(invokeId),
                new ReceiveErrorBody(invokeId, new ErrorContent(expectedError))
            )
        );
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.GetReceiveId(invokeId), new ReceiveBody(invokeId, "late-chunk"))
        );
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.GetReceiveStreamEndId(invokeId), new StreamEndBody(invokeId))
        );

        var actual = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await enumerator.MoveNextAsync()
        );
        Assert.Same(expectedError, actual);
    }
}
