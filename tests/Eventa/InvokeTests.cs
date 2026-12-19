using Eventa.Internal;
using Eventa.Internal.Invoke;
using Eventa.Protocol.Invoke;

namespace Eventa.Tests;

public class InvokeTests
{
    private const string InvokeContentType = "application/vnd.eventa.runtime-value; protocol=invoke";

    [Fact]
    public async Task InvokeAsync_HandlesRequestResponse()
    {
        using EventContext context = new();
        InvokeEventDefinition<UserResponse, UserRequest> definition = new("user-lookup");

        using var _ = context.RegisterInvokeHandler(
            definition,
            (request, _) => Task.FromResult(new UserResponse($"{request.Name}-{request.Age}"))
        );

        var client = context.CreateInvokeClient(definition);
        var result = await client.InvokeAsync(new UserRequest("alice", 25), CancellationToken.None);

        Assert.Equal(new UserResponse("alice-25"), result);
    }

    [Fact]
    public async Task InvokeAsync_SupportsSyncLazyContextFactory()
    {
        using EventContext context = new();
        InvokeEventDefinition<UserResponse, UserRequest> definition = new("user-lookup");
        var factoryCalls = 0;

        using var _ = context.RegisterInvokeHandler(
            definition,
            (request, _) => Task.FromResult(new UserResponse($"{request.Name}-{request.Age}"))
        );

        var client = EventInvoke.CreateInvokeClient(
            () =>
            {
                factoryCalls++;
                return context;
            },
            definition
        );

        var result = await client.InvokeAsync(new UserRequest("alice", 25), CancellationToken.None);

        Assert.Equal(1, factoryCalls);
        Assert.Equal(new UserResponse("alice-25"), result);
    }

    [Fact]
    public async Task InvokeAsync_PropagatesHandlerErrorsWithRequestData()
    {
        using EventContext context = new();
        InvokeEventDefinition<UserResponse, UserRequest> definition = new("user-lookup");

        using var _ = context.RegisterInvokeHandler(
            definition,
            (request, _) =>
                Task.FromException<UserResponse>(
                    new InvalidOperationException($"Error processing request for {request.Name} aged {request.Age}")
                )
        );

        var client = context.CreateInvokeClient(definition);
        var actual = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            client.InvokeAsync(new UserRequest("alice", 25), CancellationToken.None)
        );

        Assert.Equal("Error processing request for alice aged 25", actual.Message);
    }

    [Fact]
    public async Task InvokeAsync_PreservesTheExactHandlerErrorInstance()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> definition = new("user-lookup");
        InvalidOperationException expected = new("invoke handler failed");

        using var _ = context.RegisterInvokeHandler(
            definition,
            (string _, CancellationToken _) => Task.FromException<string>(expected)
        );

        var client = context.CreateInvokeClient(definition);
        var actual = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            client.InvokeAsync("request", CancellationToken.None)
        );

        Assert.Same(expected, actual);
    }

    [Fact]
    public async Task InvokeAsync_AbortsInvokeAndNotifiesHandler()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, CancelRequest> definition = new("cancellable");
        TaskCompletionSource<bool> handlerNotified = new(TaskCreationOptions.RunContinuationsAsynchronously);

        using var _ = context.RegisterInvokeHandler(
            definition,
            async (CancelRequest _, CancellationToken cancellationToken) =>
            {
                using var registration = cancellationToken.Register(() => handlerNotified.TrySetResult(true));
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
                return "completed";
            }
        );

        var client = context.CreateInvokeClient(definition);
        using CancellationTokenSource cancellationSource = new();

        var pending = client.InvokeAsync(new CancelRequest(1), cancellationSource.Token);
        cancellationSource.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await pending);
        await handlerNotified.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task InvokeAsync_WithPreCanceledToken_EmitsAbortOnlyOnce()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> definition = new("pre-canceled");
        var sendCount = 0;
        var abortCount = 0;

        using var _ = context.Subscribe(
            definition.SendId,
            _ =>
            {
                sendCount++;
                return Task.CompletedTask;
            }
        );
        using var __ = context.Subscribe(
            definition.SendAbortId,
            _ =>
            {
                abortCount++;
                return Task.CompletedTask;
            }
        );

        var client = context.CreateInvokeClient(definition);
        using CancellationTokenSource cancellationSource = new();
        cancellationSource.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await client.InvokeAsync("request", cancellationSource.Token)
        );

        Assert.Equal(0, sendCount);
        Assert.Equal(1, abortCount);
    }

    [Fact]
    public async Task InvokeAsync_OnAlreadyDisposedContext_CancelsWithoutSendingRequestOrAbort()
    {
        EventContext context = new();
        InvokeEventDefinition<string, string> definition = new("disposed-before-send");
        var sendCount = 0;
        var abortCount = 0;

        using var _ = context.Subscribe(
            definition.SendId,
            _ =>
            {
                sendCount++;
                return Task.CompletedTask;
            }
        );
        using var __ = context.Subscribe(
            definition.SendAbortId,
            _ =>
            {
                abortCount++;
                return Task.CompletedTask;
            }
        );

        context.Dispose();

        var client = context.CreateInvokeClient(definition);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            client.InvokeAsync("request", CancellationToken.None)
        );

        Assert.Equal(0, sendCount);
        Assert.Equal(0, abortCount);
    }

    [Fact]
    public async Task RegisterInvokeHandler_DoesNotEmitResponseAfterAbortWinsTheRace()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("unary-abort-wins");
        const string invokeId = "invoke-unary-abort-wins";
        TaskCompletionSource<bool> handlerStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource allowCompletion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource<ReceiveBody> responseEmitted = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        using var _ = context.Subscribe(
            definition.GetReceiveId(invokeId),
            delivery =>
            {
                if (delivery.eventa.body is ReceiveBody body && body.InvokeId == invokeId)
                {
                    responseEmitted.TrySetResult(body);
                }

                return Task.CompletedTask;
            }
        );
        using var __ = context.RegisterInvokeHandler(
            definition,
            async (int _, CancellationToken _) =>
            {
                handlerStarted.TrySetResult(true);
                await allowCompletion.Task.WaitAsync(TestContext.Current.CancellationToken);
                return 42;
            }
        );

        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendId, new SendBody(invokeId, 1))
        );
        await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendAbortId, new AbortBody(invokeId, "stop"))
        );
        allowCompletion.TrySetResult();
        await Task.Delay(200, TestContext.Current.CancellationToken);

        Assert.False(responseEmitted.Task.IsCompleted);
    }

    [Fact]
    public async Task InvokeAsync_DoesNotEmitAbortAfterResponseWinsTheRace()
    {
        InvokeEventDefinition<string, string> definition = new("cancel-after-response");
        using BlockingDisposeEventContext context = new($"{definition.Tag}-receive-");
        var abortCount = 0;

        using var abortSubscription = context.Subscribe(
            definition.SendAbortId,
            _ =>
            {
                Interlocked.Increment(ref abortCount);
                return Task.CompletedTask;
            }
        );
        using var sendSubscription = context.Subscribe(
            definition.SendId,
            delivery =>
            {
                var sendBody = Assert.IsType<SendBody>(delivery.eventa.body);
                _ = Task.Run(() =>
                    context.EmitAsync(
                        InvokeContentType,
                        new EventMessage(
                            definition.GetReceiveId(sendBody.InvokeId),
                            new ReceiveBody(sendBody.InvokeId, "completed")
                        )
                    )
                );
                return Task.CompletedTask;
            }
        );

        var client = context.CreateInvokeClient(definition);
        using CancellationTokenSource cancellationSource = new();

        var pending = client.InvokeAsync("request", cancellationSource.Token);
        await context.BlockedDisposeStarted.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        cancellationSource.Cancel();
        context.ReleaseBlockedDispose();

        var result = await pending;

        Assert.Equal("completed", result);
        Assert.Equal(0, Volatile.Read(ref abortCount));
    }

    [Fact]
    public async Task InvokeAsync_IsolatesConcurrentRequests()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("double");

        using var _ = context.RegisterInvokeHandler(definition, (request, _) => Task.FromResult(request * 2));

        var client = context.CreateInvokeClient(definition);
        var results = await Task.WhenAll(
            client.InvokeAsync(10, CancellationToken.None),
            client.InvokeAsync(20, CancellationToken.None),
            client.InvokeAsync(50, CancellationToken.None)
        );

        Assert.Equal([20, 40, 100], results);
    }

    [Fact]
    public async Task RegisterInvokeHandler_DeduplicatesTheSameHandlerInstance()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("double");
        var callCount = 0;
        Func<int, CancellationToken, Task<int>> handler = (request, _) =>
        {
            callCount++;
            return Task.FromResult(request * 2);
        };

        using var _ = context.RegisterInvokeHandler(definition, handler);
        using var __ = context.RegisterInvokeHandler(definition, handler);

        var client = context.CreateInvokeClient(definition);
        var result = await client.InvokeAsync(21, CancellationToken.None);

        Assert.Equal(42, result);
        Assert.Equal(1, callCount);
    }

    [Fact]
    public async Task RegisterInvokeHandler_ReturnedSubscriptionRemovesOnlyTheRequestedHandler()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> definition = new("echo");
        var strongCalls = 0;
        var weakCalls = 0;

        using var _ = context.RegisterInvokeHandler(
            definition,
            (request, _) =>
            {
                Interlocked.Increment(ref strongCalls);
                return Task.FromResult(request);
            }
        );

        var weakSubscription = context.RegisterInvokeHandler(
            definition,
            (request, _) =>
            {
                Interlocked.Increment(ref weakCalls);
                return Task.FromResult(request);
            }
        );

        var client = context.CreateInvokeClient(definition);

        await client.InvokeAsync("test", CancellationToken.None);
        Assert.Equal(1, Volatile.Read(ref strongCalls));
        Assert.Equal(1, Volatile.Read(ref weakCalls));

        weakSubscription.Dispose();

        await client.InvokeAsync("test", CancellationToken.None);
        Assert.Equal(2, Volatile.Read(ref strongCalls));
        Assert.Equal(1, Volatile.Read(ref weakCalls));
    }

    [Fact]
    public async Task InvokeAsync_WithRequestStream_ReturnsUnaryResponse()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("sum-client-stream");
        List<int> received = [];

        using var _ = context.RegisterInvokeHandler(
            definition,
            async (IAsyncEnumerable<int> request, CancellationToken cancellationToken) =>
            {
                var sum = 0;
                await foreach (var value in request.WithCancellation(cancellationToken))
                {
                    received.Add(value);
                    sum += value;
                }

                return sum;
            }
        );

        var client = context.CreateInvokeClient(definition);
        var result = await client.InvokeAsync(Numbers(1, 2, 3), CancellationToken.None);

        Assert.Equal([1, 2, 3], received);
        Assert.Equal(6, result);
    }

    [Fact]
    public async Task InvokeAsync_WithEmptyRequestStream_ReturnsUnaryResponse()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("sum-empty-client-stream");
        List<int> received = [];

        using var _ = context.RegisterInvokeHandler(
            definition,
            async (IAsyncEnumerable<int> request, CancellationToken cancellationToken) =>
            {
                var sum = 0;
                await foreach (var value in request.WithCancellation(cancellationToken))
                {
                    received.Add(value);
                    sum += value;
                }

                return sum;
            }
        );

        var client = context.CreateInvokeClient(definition);
        var result = await client.InvokeAsync(Numbers(), CancellationToken.None);

        Assert.Empty(received);
        Assert.Equal(0, result);
    }

    [Fact]
    public async Task InvokeAsync_WithRequestStreamAndPreCanceledToken_DoesNotEnumerateRequest()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("sum-client-stream-precanceled");
        var requestEnumerationCount = 0;
        var sendCount = 0;
        var abortCount = 0;

        async IAsyncEnumerable<int> Requests()
        {
            requestEnumerationCount++;
            await Task.Yield();
            yield return 1;
        }

        using var _ = context.Subscribe(
            definition.SendId,
            _ =>
            {
                sendCount++;
                return Task.CompletedTask;
            }
        );
        using var __ = context.Subscribe(
            definition.SendAbortId,
            _ =>
            {
                abortCount++;
                return Task.CompletedTask;
            }
        );
        using CancellationTokenSource cancellationSource = new();
        await cancellationSource.CancelAsync();

        var client = context.CreateInvokeClient(definition);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            client.InvokeAsync(Requests(), cancellationSource.Token)
        );

        Assert.Equal(0, requestEnumerationCount);
        Assert.Equal(0, sendCount);
        Assert.Equal(1, abortCount);
    }

    [Fact]
    public async Task InvokeAsync_WithRequestStream_PropagatesHandlerError()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("sum-client-stream-error");
        InvalidOperationException expected = new("stream handler failed");

        using var _ = context.RegisterInvokeHandler(
            definition,
            async (IAsyncEnumerable<int> request, CancellationToken cancellationToken) =>
            {
                await foreach (var _ in request.WithCancellation(cancellationToken)) { }

                throw expected;
            }
        );

        var client = context.CreateInvokeClient(definition);
        var actual = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            client.InvokeAsync(Numbers(1), CancellationToken.None)
        );

        Assert.Same(expected, actual);
    }

    [Fact]
    public async Task RegisterInvokeHandler_AcceptsRequestStreamProtocolMessages()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("sum");
        const string invokeId = "invoke-1";
        TaskCompletionSource<ReceiveBody> response = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> received = [];

        using var _ = context.Subscribe(
            definition.GetReceiveId(invokeId),
            delivery =>
            {
                if (delivery.eventa.body is ReceiveBody body && body.InvokeId == invokeId)
                {
                    response.TrySetResult(body);
                }

                return Task.CompletedTask;
            }
        );
        using var __ = context.Subscribe(
            definition.GetReceiveErrorId(invokeId),
            delivery =>
            {
                if (delivery.eventa.body is ReceiveErrorBody body && body.InvokeId == invokeId)
                {
                    response.TrySetException(InvokeProtocol.ToException(body.Content.Error));
                }

                return Task.CompletedTask;
            }
        );
        using var ___ = context.RegisterInvokeHandler(
            definition,
            async (IAsyncEnumerable<int> request, CancellationToken cancellationToken) =>
            {
                var sum = 0;
                await foreach (var value in request.WithCancellation(cancellationToken))
                {
                    received.Add(value);
                    sum += value;
                }

                return sum;
            }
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
            new EventMessage(definition.SendId, new SendBody(invokeId, 3, IsReqStream: true))
        );
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendStreamEndId, new StreamEndBody(invokeId))
        );

        var result = await response.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Equal([1, 2, 3], received);
        Assert.Equal(new ReceiveBody(invokeId, 6), result);
    }

    [Fact]
    public async Task RegisterInvokeHandler_AcceptsEmptyRequestStreamProtocolMessages()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("sum-empty");
        const string invokeId = "invoke-empty";
        TaskCompletionSource<ReceiveBody> response = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> received = [];

        using var _ = context.Subscribe(
            definition.GetReceiveId(invokeId),
            delivery =>
            {
                if (delivery.eventa.body is ReceiveBody body && body.InvokeId == invokeId)
                {
                    response.TrySetResult(body);
                }

                return Task.CompletedTask;
            }
        );
        using var __ = context.RegisterInvokeHandler(
            definition,
            async (IAsyncEnumerable<int> request, CancellationToken cancellationToken) =>
            {
                var sum = 0;
                await foreach (var value in request.WithCancellation(cancellationToken))
                {
                    received.Add(value);
                    sum += value;
                }

                return sum;
            }
        );

        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendStreamEndId, new StreamEndBody(invokeId))
        );

        var result = await response.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Empty(received);
        Assert.Equal(new ReceiveBody(invokeId, 0), result);
    }

    [Fact]
    public async Task RegisterInvokeHandler_NotifiesHandlerWhenRequestStreamIsAborted()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("sum-abort");
        const string invokeId = "invoke-1";
        TaskCompletionSource<bool> handlerNotified = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource<bool> handlerCompleted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> received = [];
        Exception? handlerError = null;

        using var _ = context.RegisterInvokeHandler(
            definition,
            async (IAsyncEnumerable<int> request, CancellationToken cancellationToken) =>
            {
                using var registration = cancellationToken.Register(() => handlerNotified.TrySetResult(true));
                var sum = 0;

                try
                {
                    await foreach (var value in request.WithCancellation(cancellationToken))
                    {
                        received.Add(value);
                        sum += value;
                    }
                }
                catch (Exception error)
                {
                    handlerError = error;
                }
                finally
                {
                    handlerCompleted.TrySetResult(true);
                }

                return sum;
            }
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
            new EventMessage(definition.SendId, new SendBody(invokeId, 3, IsReqStream: true))
        );
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendId, new SendBody(invokeId, 4, IsReqStream: true))
        );
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendAbortId, new AbortBody(invokeId, "stop"))
        );

        await handlerCompleted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await handlerNotified.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Equal([1, 2, 3, 4], received);
        Assert.NotNull(handlerError);
        Assert.IsAssignableFrom<OperationCanceledException>(handlerError);
    }

    [Fact]
    public async Task RegisterInvokeHandler_RequestStreamAbortDoesNotEmitResponseAfterAbortWinsTheRace()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("sum-abort-ignores-cancel");
        const string invokeId = "invoke-request-abort-wins";
        TaskCompletionSource<bool> handlerStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource allowCompletion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource<ReceiveBody> responseEmitted = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        using var _ = context.Subscribe(
            definition.GetReceiveId(invokeId),
            delivery =>
            {
                if (delivery.eventa.body is ReceiveBody body && body.InvokeId == invokeId)
                {
                    responseEmitted.TrySetResult(body);
                }

                return Task.CompletedTask;
            }
        );
        using var __ = context.RegisterInvokeHandler(
            definition,
            async (IAsyncEnumerable<int> request, CancellationToken cancellationToken) =>
            {
                handlerStarted.TrySetResult(true);

                try
                {
                    await foreach (var _ in request.WithCancellation(cancellationToken)) { }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }

                await allowCompletion.Task.WaitAsync(TestContext.Current.CancellationToken);
                return 42;
            }
        );

        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendId, new SendBody(invokeId, 1, IsReqStream: true))
        );
        await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendAbortId, new AbortBody(invokeId, "stop"))
        );
        allowCompletion.TrySetResult();
        await Task.Delay(200, TestContext.Current.CancellationToken);

        Assert.False(responseEmitted.Task.IsCompleted);
    }

    private sealed record CancelRequest(int Value);

    private sealed record UserRequest(string Name, int Age);

    private sealed record UserResponse(string Id);

    private static async IAsyncEnumerable<int> Numbers(params int[] values)
    {
        foreach (var value in values)
        {
            await Task.Yield();
            yield return value;
        }
    }

    private sealed class BlockingDisposeEventContext(string blockedEventPrefix) : IEventContext
    {
        private readonly EventContext _inner = new();
        private readonly TaskCompletionSource<bool> _blockedDisposeStarted = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource<bool> _releaseBlockedDispose = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        public CancellationToken CancellationToken => _inner.CancellationToken;

        public Task BlockedDisposeStarted => _blockedDisposeStarted.Task;

        public void ReleaseBlockedDispose()
        {
            _releaseBlockedDispose.TrySetResult(true);
        }

        public Task EmitAsync(string contentType, EventMessage eventa)
        {
            return _inner.EmitAsync(contentType, eventa);
        }

        public IDisposable Subscribe(string eventId, Func<Delivery, Task> handler)
        {
            var subscription = _inner.Subscribe(eventId, handler);

            return new ActionDisposable(() =>
            {
                if (eventId.StartsWith(blockedEventPrefix, StringComparison.Ordinal))
                {
                    _blockedDisposeStarted.TrySetResult(true);
                    _releaseBlockedDispose.Task.GetAwaiter().GetResult();
                }

                subscription.Dispose();
            });
        }

        public void Dispose()
        {
            _inner.Dispose();
        }
    }
}
