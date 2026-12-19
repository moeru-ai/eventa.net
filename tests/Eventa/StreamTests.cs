using System.Runtime.CompilerServices;

using Eventa.Protocol.Invoke;

namespace Eventa.Tests;

public class StreamTests
{
    private const string InvokeContentType = "application/vnd.eventa.runtime-value; protocol=invoke";

    [Fact]
    public async Task InvokeStreamClient_ReturnsServerStreamResults()
    {
        using EventContext context = new();
        InvokeEventDefinition<ProfileResponse, UserRequest> definition = new("profile");

        using var _ = context.RegisterStreamHandler(definition, static (request, _) => ProfileStreamAsync(request));

        var client = context.CreateStreamClient(definition);
        var results = await CollectAsync(client.InvokeAsync(new UserRequest("alice", 25), CancellationToken.None));

        Assert.Equal<ProfileResponse>(
            [
                new ParametersResponse("alice", 25),
                new ProgressResponse(20),
                new ProgressResponse(40),
                new ProgressResponse(60),
                new ProgressResponse(80),
                new ProgressResponse(100),
                new ResultResponse(true),
            ],
            results
        );
    }

    [Fact]
    public async Task InvokeStreamClient_SupportsSyncLazyContextFactory()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("lazy-stream");
        var factoryCalls = 0;

        using var _ = context.RegisterStreamHandler(definition, static (request, _) => CountAsync(request));

        var client = EventInvoke.CreateStreamClient(
            () =>
            {
                factoryCalls++;
                return context;
            },
            definition
        );

        var results = await CollectAsync(client.InvokeAsync(3, CancellationToken.None));

        Assert.Equal(1, factoryCalls);
        Assert.Equal([1, 2, 3], results);

        static async IAsyncEnumerable<int> CountAsync(int request)
        {
            for (var value = 1; value <= request; value++)
            {
                await Task.Yield();
                yield return value;
            }
        }
    }

    [Fact]
    public async Task ToStreamHandler_SupportsCallbackStyleHandlers()
    {
        using EventContext context = new();
        InvokeEventDefinition<ProfileResponse, UserRequest> definition = new("callback-stream");

        using var _ = context.RegisterStreamHandler(
            definition,
            EventInvoke.ToStreamHandler<ProfileResponse, UserRequest>(
                static async (request, emit, _) =>
                {
                    await emit(new ParametersResponse(request.Name, request.Age));

                    for (var progress = 20; progress <= 100; progress += 20)
                    {
                        await emit(new ProgressResponse(progress));
                    }

                    await emit(new ResultResponse(true));
                }
            )
        );

        var client = context.CreateStreamClient(definition);
        var results = await CollectAsync(client.InvokeAsync(new UserRequest("alice", 25), CancellationToken.None));

        Assert.Equal<ProfileResponse>(
            [
                new ParametersResponse("alice", 25),
                new ProgressResponse(20),
                new ProgressResponse(40),
                new ProgressResponse(60),
                new ProgressResponse(80),
                new ProgressResponse(100),
                new ResultResponse(true),
            ],
            results
        );
    }

    [Fact]
    public async Task InvokeStreamClient_IsolatesConcurrentStreams()
    {
        using EventContext context = new();
        InvokeEventDefinition<ConcurrentResponse, StreamRequest> definition = new("progress");

        using var _ = context.RegisterStreamHandler(definition, static (request, _) => ProgressAsync(request));

        var client = context.CreateStreamClient(definition);
        var aliceTask = CollectAsync(client.InvokeAsync(new StreamRequest("alice", 3), CancellationToken.None));
        var bobTask = CollectAsync(client.InvokeAsync(new StreamRequest("bob", 2), CancellationToken.None));
        var cathyTask = CollectAsync(client.InvokeAsync(new StreamRequest("cathy", 4), CancellationToken.None));

        var results = await Task.WhenAll(aliceTask, bobTask, cathyTask);

        Assert.Equal(
            [
                new ConcurrentProgress("alice", 1),
                new ConcurrentProgress("alice", 2),
                new ConcurrentProgress("alice", 3),
                new ConcurrentResult("alice"),
            ],
            results[0]
        );
        Assert.Equal(
            [new ConcurrentProgress("bob", 1), new ConcurrentProgress("bob", 2), new ConcurrentResult("bob")],
            results[1]
        );
        Assert.Equal(
            [
                new ConcurrentProgress("cathy", 1),
                new ConcurrentProgress("cathy", 2),
                new ConcurrentProgress("cathy", 3),
                new ConcurrentProgress("cathy", 4),
                new ConcurrentResult("cathy"),
            ],
            results[2]
        );
    }

    [Fact]
    public async Task InvokeStreamClient_SurfacesHandlerErrors()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> definition = new("failing-stream");
        InvalidOperationException expected = new("stream handler failure");

        using var _ = context.RegisterStreamHandler(
            definition,
            (string _, CancellationToken _) => ThrowAsync<string>(expected)
        );

        var client = context.CreateStreamClient(definition);
        var stream = client.InvokeAsync("hello", CancellationToken.None);
        var actual = await Assert.ThrowsAsync<InvalidOperationException>(() => DrainAsync(stream));

        Assert.Same(expected, actual);
    }

    [Fact]
    public async Task InvokeStreamClient_AbortsStreamAndNotifiesHandler()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> definition = new("cancellable-stream");
        TaskCompletionSource<bool> handlerNotified = new(TaskCreationOptions.RunContinuationsAsynchronously);

        async IAsyncEnumerable<string> Handler(string _, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            using var registration = cancellationToken.Register(() => handlerNotified.TrySetResult(true));
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            yield break;
        }

        using var _ = context.RegisterStreamHandler(definition, Handler);

        var client = context.CreateStreamClient(definition);
        using CancellationTokenSource cancellationSource = new();
        var stream = client.InvokeAsync("hello", cancellationSource.Token);
        var draining = DrainAsync(stream);

        cancellationSource.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await draining);
        await handlerNotified.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task InvokeStreamClient_WithPreCanceledToken_EmitsAbortOnlyOnce_WithoutSendingRequest()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> definition = new("pre-canceled-stream");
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
        using CancellationTokenSource cancellationSource = new();
        cancellationSource.Cancel();

        var client = context.CreateStreamClient(definition);
        var stream = client.InvokeAsync("hello", cancellationSource.Token);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => DrainAsync(stream));

        Assert.Equal(0, sendCount);
        Assert.Equal(1, abortCount);
    }

    [Fact]
    public async Task InvokeStreamClient_WithPreCanceledToken_DoesNotEnumerateRequestStreamInput()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("pre-canceled-request-stream");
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
        cancellationSource.Cancel();

        var client = context.CreateStreamClient(definition);
        var stream = client.InvokeAsync(Requests(), cancellationSource.Token);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => DrainAsync(stream));

        Assert.Equal(0, requestEnumerationCount);
        Assert.Equal(0, sendCount);
        Assert.Equal(1, abortCount);
    }

    [Fact]
    public async Task DisposingAsyncEnumerator_NotifiesTheStreamHandler()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("cancel-stream");
        TaskCompletionSource<bool> handlerNotified = new(TaskCreationOptions.RunContinuationsAsynchronously);

        async IAsyncEnumerable<int> Handler(int request, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            using var registration = cancellationToken.Register(() => handlerNotified.TrySetResult(true));

            yield return request;
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
        }

        using var _ = context.RegisterStreamHandler(definition, Handler);

        var client = context.CreateStreamClient(definition);
        var stream = client.InvokeAsync(7, CancellationToken.None);
        await using var enumerator = stream.GetAsyncEnumerator(TestContext.Current.CancellationToken);

        Assert.True(await enumerator.MoveNextAsync());
        Assert.Equal(7, enumerator.Current);

        await enumerator.DisposeAsync();
        await handlerNotified.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task DisposingAsyncEnumerator_StopsRequestStreamSender_AndPreventsLateRequests()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("dispose-request-stream");
        TaskCompletionSource<bool> firstInvocationCanceled = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource<bool> secondInvocationStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource<bool> allowSecondRequest = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> observedRequests = [];
        Lock sync = new();
        var handlerStarts = 0;

        async IAsyncEnumerable<int> Requests([EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            yield return 1;

            try
            {
                await allowSecondRequest.Task.WaitAsync(cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                yield break;
            }

            yield return 2;
        }

        async IAsyncEnumerable<int> Handler(
            IAsyncEnumerable<int> request,
            [EnumeratorCancellation] CancellationToken cancellationToken
        )
        {
            var invocation = Interlocked.Increment(ref handlerStarts);
            using var registration =
                invocation == 1
                    ? cancellationToken.Register(() => firstInvocationCanceled.TrySetResult(true))
                    : default;

            if (invocation == 2)
            {
                secondInvocationStarted.TrySetResult(true);
            }

            await foreach (var value in request.WithCancellation(cancellationToken))
            {
                lock (sync)
                {
                    observedRequests.Add(value);
                }

                yield return value;
            }
        }

        using var _ = context.RegisterStreamHandler(definition, Handler);

        var client = context.CreateStreamClient(definition);
        var stream = client.InvokeAsync(
            Requests(TestContext.Current.CancellationToken),
            TestContext.Current.CancellationToken
        );
        await using var enumerator = stream.GetAsyncEnumerator(TestContext.Current.CancellationToken);

        Assert.True(await enumerator.MoveNextAsync());
        Assert.Equal(1, enumerator.Current);

        await enumerator.DisposeAsync();
        await firstInvocationCanceled.Task.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);

        allowSecondRequest.TrySetResult(true);
        await Task.Delay(200, TestContext.Current.CancellationToken);

        Assert.False(secondInvocationStarted.Task.IsCompleted);
        Assert.Equal(1, Volatile.Read(ref handlerStarts));

        lock (sync)
        {
            Assert.Equal([1], observedRequests);
        }
    }

    [Fact]
    public async Task CompletingResponseStream_StopsRequestStreamSender_AndPreventsLateRequests()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("complete-request-stream");
        TaskCompletionSource<bool> secondInvocationStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource<bool> allowSecondRequest = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> observedRequests = [];
        Lock sync = new();
        var handlerStarts = 0;

        async IAsyncEnumerable<int> Requests([EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            yield return 1;

            try
            {
                await allowSecondRequest.Task.WaitAsync(cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                yield break;
            }

            yield return 2;
        }

        async IAsyncEnumerable<int> Handler(
            IAsyncEnumerable<int> request,
            [EnumeratorCancellation] CancellationToken cancellationToken
        )
        {
            var invocation = Interlocked.Increment(ref handlerStarts);
            if (invocation == 2)
            {
                secondInvocationStarted.TrySetResult(true);
            }

            await foreach (var value in request.WithCancellation(cancellationToken))
            {
                lock (sync)
                {
                    observedRequests.Add(value);
                }

                yield return value;
                yield break;
            }
        }

        using var _ = context.RegisterStreamHandler(definition, Handler);

        var client = context.CreateStreamClient(definition);
        var results = await CollectAsync(
            client.InvokeAsync(Requests(TestContext.Current.CancellationToken), TestContext.Current.CancellationToken)
        );

        Assert.Equal([1], results);

        allowSecondRequest.TrySetResult(true);
        await Task.Delay(200, TestContext.Current.CancellationToken);

        Assert.False(secondInvocationStarted.Task.IsCompleted);
        Assert.Equal(1, Volatile.Read(ref handlerStarts));

        lock (sync)
        {
            Assert.Equal([1], observedRequests);
        }
    }

    [Fact]
    public async Task InvokeStreamClient_SupportsRequestStreamInput()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("sum-stream");

        using var _ = context.RegisterStreamHandler(
            definition,
            static (request, cancellationToken) => SumAsync(request, cancellationToken)
        );

        var client = context.CreateStreamClient(definition);
        var results = await CollectAsync(client.InvokeAsync(Numbers(1, 2, 3), CancellationToken.None));

        Assert.Equal([6], results);
    }

    [Fact]
    public async Task InvokeStreamClient_SupportsEmptyRequestStreamInput()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("sum-stream-empty");

        using var _ = context.RegisterStreamHandler(
            definition,
            static (request, cancellationToken) => SumAsync(request, cancellationToken)
        );

        var client = context.CreateStreamClient(definition);
        var results = await CollectAsync(client.InvokeAsync(Numbers(), CancellationToken.None))
            .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Equal([0], results);
    }

    [Fact]
    public async Task RegisterStreamHandler_CompletesEmptyRequestStreamProtocolMessages()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("sum-stream-empty-protocol");
        const string invokeId = "invoke-empty";
        TaskCompletionSource<ReceiveBody> response = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource<bool> streamEnded = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> received = [];
        var handlerStarts = 0;

        async IAsyncEnumerable<int> Handler(
            IAsyncEnumerable<int> request,
            [EnumeratorCancellation] CancellationToken cancellationToken
        )
        {
            Interlocked.Increment(ref handlerStarts);

            await foreach (var value in request.WithCancellation(cancellationToken))
            {
                received.Add(value);
                yield return value;
            }

            yield return 0;
        }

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
            definition.GetReceiveStreamEndId(invokeId),
            delivery =>
            {
                if (delivery.eventa.body is StreamEndBody body && body.InvokeId == invokeId)
                {
                    streamEnded.TrySetResult(true);
                }

                return Task.CompletedTask;
            }
        );
        using var ___ = context.RegisterStreamHandler(definition, Handler);

        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendStreamEndId, new StreamEndBody(invokeId))
        );

        var result = await response.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await streamEnded.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Equal(1, Volatile.Read(ref handlerStarts));
        Assert.Empty(received);
        Assert.Equal(new ReceiveBody(invokeId, 0), result);
    }

    [Fact]
    public async Task InvokeStreamClient_AbortsRequestStreamAndNotifiesHandler()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("abort-request-stream");
        TaskCompletionSource<bool> handlerNotified = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource<bool> fourthReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> received = [];
        List<int> responses = [];
        Exception? handlerError = null;
        Exception? readError = null;

        async IAsyncEnumerable<int> Requests([EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            for (var value = 1; value <= 4; value++)
            {
                await Task.Yield();
                yield return value;
            }

            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
        }

        async IAsyncEnumerable<int> Handler(
            IAsyncEnumerable<int> request,
            [EnumeratorCancellation] CancellationToken cancellationToken
        )
        {
            using var registration = cancellationToken.Register(() => handlerNotified.TrySetResult(true));
            await using var enumerator = request.GetAsyncEnumerator(cancellationToken);

            while (true)
            {
                int value;

                try
                {
                    if (!await enumerator.MoveNextAsync()) yield break;

                    value = enumerator.Current;
                }
                catch (Exception error)
                {
                    handlerError = error;
                    throw;
                }

                received.Add(value);
                yield return value;
            }
        }

        using var _ = context.RegisterStreamHandler(definition, Handler);
        using CancellationTokenSource cancellationSource = new();
        var client = context.CreateStreamClient(definition);
        var stream = client.InvokeAsync(Requests(TestContext.Current.CancellationToken), cancellationSource.Token);
        var readTask = Task.Run(
            async () =>
            {
                try
                {
                    await foreach (var value in stream)
                    {
                        responses.Add(value);
                        if (value == 4)
                        {
                            fourthReceived.TrySetResult(true);
                        }
                    }
                }
                catch (Exception error)
                {
                    readError = error;
                }
            },
            TestContext.Current.CancellationToken
        );

        await fourthReceived.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        cancellationSource.Cancel();

        await readTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await handlerNotified.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Equal([1, 2, 3, 4], received);
        Assert.Equal([1, 2, 3, 4], responses);
        Assert.NotNull(handlerError);
        Assert.NotNull(readError);
        Assert.IsAssignableFrom<OperationCanceledException>(handlerError);
        Assert.IsAssignableFrom<OperationCanceledException>(readError);
    }

    [Fact]
    public async Task InvokeStreamClient_AbortsRequestStreamBeforeFirstItem_DoesNotActivateHandlerOnAbortAlone()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("abort-request-stream-before-first-item");
        var handlerStarts = 0;
        var abortCount = 0;
        Exception? readError = null;

        async IAsyncEnumerable<int> Requests([EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            TaskCompletionSource requestCanceled = new(TaskCreationOptions.RunContinuationsAsynchronously);
            using var registration = cancellationToken.Register(() => requestCanceled.TrySetResult());
            await requestCanceled.Task.WaitAsync(TestContext.Current.CancellationToken);
            yield break;
        }

        async IAsyncEnumerable<int> Handler(
            IAsyncEnumerable<int> request,
            [EnumeratorCancellation] CancellationToken cancellationToken
        )
        {
            Interlocked.Increment(ref handlerStarts);
            await foreach (var value in request.WithCancellation(cancellationToken))
            {
                yield return value;
            }
        }

        using var _ = context.Subscribe(
            definition.SendAbortId,
            _ =>
            {
                Interlocked.Increment(ref abortCount);
                return Task.CompletedTask;
            }
        );
        using var __ = context.RegisterStreamHandler(definition, Handler);
        using CancellationTokenSource cancellationSource = new();
        var client = context.CreateStreamClient(definition);
        var stream = client.InvokeAsync(Requests(TestContext.Current.CancellationToken), cancellationSource.Token);
        var readTask = Task.Run(
            async () =>
            {
                try
                {
                    await DrainAsync(stream);
                }
                catch (Exception error)
                {
                    readError = error;
                }
            },
            TestContext.Current.CancellationToken
        );

        cancellationSource.Cancel();

        await readTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await Task.Delay(50, TestContext.Current.CancellationToken);

        Assert.Equal(1, Volatile.Read(ref abortCount));
        Assert.Equal(0, Volatile.Read(ref handlerStarts));
        Assert.NotNull(readError);
        Assert.IsAssignableFrom<OperationCanceledException>(readError);
    }

    [Fact]
    public async Task InvokeStreamClient_RequestProducerCanRegisterAfterClientCancellation()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("late-register-after-client-cancellation");
        TaskCompletionSource<bool> producerWaiting = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource allowLateRegister = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource lateRegisterCompleted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource<bool> lateRegisterCallbackInvoked = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Exception? lateRegisterError = null;
        Exception? readError = null;

        async IAsyncEnumerable<int> Requests([EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            yield return 1;

            producerWaiting.TrySetResult(true);
            await allowLateRegister.Task.WaitAsync(TestContext.Current.CancellationToken);

            try
            {
                using var registration = cancellationToken.Register(() =>
                    lateRegisterCallbackInvoked.TrySetResult(true)
                );
            }
            catch (Exception error)
            {
                lateRegisterError = error;
            }
            finally
            {
                lateRegisterCompleted.TrySetResult();
            }
        }

        using CancellationTokenSource cancellationSource = new();
        var client = context.CreateStreamClient(definition);
        var stream = client.InvokeAsync(Requests(TestContext.Current.CancellationToken), cancellationSource.Token);
        var readTask = Task.Run(
            async () =>
            {
                try
                {
                    await DrainAsync(stream);
                }
                catch (Exception error)
                {
                    readError = error;
                }
            },
            TestContext.Current.CancellationToken
        );

        await producerWaiting.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        cancellationSource.Cancel();
        await readTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        allowLateRegister.TrySetResult();

        await lateRegisterCompleted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await lateRegisterCallbackInvoked.Task.WaitAsync(
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken
        );

        Assert.Null(lateRegisterError);
        Assert.NotNull(readError);
        Assert.IsAssignableFrom<OperationCanceledException>(readError);
    }

    [Fact]
    public async Task ToStreamHandler_SupportsRequestStreamInput()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, IAsyncEnumerable<int>> definition = new("callback-sum-stream");

        using var _ = context.RegisterStreamHandler(
            definition,
            EventInvoke.ToStreamHandler<int, IAsyncEnumerable<int>>(
                async (request, emit, cancellationToken) =>
                {
                    var sum = 0;

                    await foreach (var value in request.WithCancellation(cancellationToken))
                    {
                        sum += value;
                    }

                    await emit(sum);
                }
            )
        );

        var client = context.CreateStreamClient(definition);
        var results = await CollectAsync(client.InvokeAsync(Numbers(4, 5, 6), CancellationToken.None));

        Assert.Equal([15], results);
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

    private static async Task DrainAsync<T>(IAsyncEnumerable<T> source)
    {
        await foreach (var _ in source) { }
    }

    private static async IAsyncEnumerable<ProfileResponse> ProfileStreamAsync(UserRequest request)
    {
        yield return new ParametersResponse(request.Name, request.Age);

        for (var progress = 20; progress <= 100; progress += 20)
        {
            await Task.Yield();
            yield return new ProgressResponse(progress);
        }

        yield return new ResultResponse(true);
    }

    private static async IAsyncEnumerable<ConcurrentResponse> ProgressAsync(StreamRequest request)
    {
        for (var step = 1; step <= request.Steps; step++)
        {
            await Task.Yield();
            yield return new ConcurrentProgress(request.Name, step);
        }

        yield return new ConcurrentResult(request.Name);
    }

    private static async IAsyncEnumerable<T> ThrowAsync<T>(Exception exception)
    {
        await Task.Yield();
        throw exception;
#pragma warning disable CS0162
        yield return default!;
#pragma warning restore CS0162
    }

    private static async IAsyncEnumerable<int> SumAsync(
        IAsyncEnumerable<int> request,
        [EnumeratorCancellation] CancellationToken cancellationToken
    )
    {
        var sum = 0;

        await foreach (var value in request.WithCancellation(cancellationToken))
        {
            sum += value;
        }

        yield return sum;
    }

    private static async IAsyncEnumerable<int> Numbers(params int[] values)
    {
        foreach (var value in values)
        {
            await Task.Yield();
            yield return value;
        }
    }

    private sealed record UserRequest(string Name, int Age);

    private abstract record ProfileResponse;

    private sealed record ParametersResponse(string Name, int Age) : ProfileResponse;

    private sealed record ProgressResponse(int Progress) : ProfileResponse;

    private sealed record ResultResponse(bool Result) : ProfileResponse;

    private sealed record StreamRequest(string Name, int Steps);

    private abstract record ConcurrentResponse;

    private sealed record ConcurrentProgress(string Name, int Step) : ConcurrentResponse;

    private sealed record ConcurrentResult(string Name) : ConcurrentResponse;
}
