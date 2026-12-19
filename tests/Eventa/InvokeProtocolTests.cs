using System.Reflection;
using System.Runtime.CompilerServices;

using Eventa.Internal;
using Eventa.Protocol.Invoke;

namespace Eventa.Tests;

public sealed class InvokeProtocolTests
{
    private const string InvokeContentType = "application/vnd.eventa.runtime-value; protocol=invoke";

    [Fact]
    public void InvokeBodies_WhenInspected_ContainNoNestedContentTypeInvokeEventTypeOrProtocolVersion()
    {
        Type[] bodyTypes =
        [
            typeof(SendBody),
            typeof(SendErrorBody),
            typeof(StreamEndBody),
            typeof(AbortBody),
            typeof(ReceiveBody),
            typeof(ErrorContent),
            typeof(ReceiveErrorBody),
        ];

        string[] forbiddenPropertyNames =
        [
            "contentType",
            "ContentType",
            "invokeType",
            "InvokeType",
            "invokeEventType",
            "InvokeEventType",
            "protocolVersion",
            "ProtocolVersion",
            "version",
            "Version",
        ];

        foreach (var bodyType in bodyTypes)
        {
            var properties = bodyType.GetProperties(BindingFlags.Instance | BindingFlags.Public);
            foreach (var property in properties)
            {
                Assert.DoesNotContain(property.Name, forbiddenPropertyNames);
            }
        }
    }

    [Fact]
    public async Task SevenFrames_UseExpectedDynamicIdsControlShapesAndSingleAuthoritativeContentType()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> definition = new("seven");
        List<Delivery> observed = [];

        using var sendSub = context.Subscribe(definition.SendId, Record);
        using var sendErrorSub = context.Subscribe(definition.SendErrorId, Record);
        using var sendEndSub = context.Subscribe(definition.SendStreamEndId, Record);
        using var sendAbortSub = context.Subscribe(definition.SendAbortId, Record);

        using var handler = context.RegisterInvokeHandler(
            definition,
            static (string request, CancellationToken _) => Task.FromResult($"ok:{request}")
        );

        var client = context.CreateInvokeClient(definition);
        var result = await client.InvokeAsync("hello", TestContext.Current.CancellationToken);

        Assert.Equal("ok:hello", result);

        var sendDelivery = Assert.Single(observed);
        Assert.Equal(definition.SendId, sendDelivery.eventa.id);
        Assert.Equal("invoke", DeliveryContentType.GetParameter(sendDelivery.contentType, "protocol"));
        var sendBody = Assert.IsType<SendBody>(sendDelivery.eventa.body);
        Assert.False(string.IsNullOrEmpty(sendBody.InvokeId));
        Assert.Equal("hello", sendBody.Content);
        Assert.NotEqual(true, sendBody.IsReqStream);

        Task Record(Delivery delivery)
        {
            observed.Add(delivery);
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task RequestStream_SetsIsReqStreamTrueOnEveryChunk_AndPreservesChunkBeforeTerminalOrdering()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("req-stream-order");
        List<(string EventId, object? Body)> frames = [];

        using var sendSub = context.Subscribe(
            definition.SendId,
            delivery =>
            {
                frames.Add((delivery.eventa.id, delivery.eventa.body));
                return Task.CompletedTask;
            }
        );
        using var endSub = context.Subscribe(
            definition.SendStreamEndId,
            delivery =>
            {
                frames.Add((delivery.eventa.id, delivery.eventa.body));
                return Task.CompletedTask;
            }
        );
        using var handler = context.RegisterInvokeHandler(
            definition,
            static async (IAsyncEnumerable<int> request, CancellationToken ct) =>
            {
                var sum = 0;
                await foreach (var value in request.WithCancellation(ct))
                {
                    sum += value;
                }

                return sum;
            }
        );

        var client = context.CreateInvokeClient(definition);
        var sum = await client.InvokeAsync(Numbers(10, 20, 30), TestContext.Current.CancellationToken);

        Assert.Equal(60, sum);
        Assert.Equal(4, frames.Count);

        var invokeId = Assert.IsType<SendBody>(frames[0].Body).InvokeId;
        for (var index = 0; index < 3; index++)
        {
            Assert.Equal(definition.SendId, frames[index].EventId);
            var chunk = Assert.IsType<SendBody>(frames[index].Body);
            Assert.Equal(invokeId, chunk.InvokeId);
            Assert.True(chunk.IsReqStream);
            Assert.Equal((index + 1) * 10, chunk.Content);
        }

        Assert.Equal(definition.SendStreamEndId, frames[3].EventId);
        var end = Assert.IsType<StreamEndBody>(frames[3].Body);
        Assert.Equal(invokeId, end.InvokeId);
    }

    [Fact]
    public async Task RequestStreamHandler_IgnoresSendWithoutIsReqStreamTrue_AndUnaryHandlerIgnoresIsReqStreamTrue()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("is-req-stream-gating");
        var unaryCalls = 0;
        var streamCalls = 0;

        using var unary = context.RegisterInvokeHandler(
            definition,
            (int value, CancellationToken _) =>
            {
                Interlocked.Increment(ref unaryCalls);
                return Task.FromResult(value);
            }
        );
        using var stream = context.RegisterInvokeHandler(
            definition,
            async (IAsyncEnumerable<int> values, CancellationToken ct) =>
            {
                Interlocked.Increment(ref streamCalls);
                var count = 0;
                await foreach (var _ in values.WithCancellation(ct))
                {
                    count++;
                }

                return count;
            }
        );

        // Unary send (isReqStream omitted / false) must only enter unary handler.
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendId, new SendBody("inv-unary", 1, IsReqStream: null))
        );
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendId, new SendBody("inv-unary-false", 2, IsReqStream: false))
        );

        // Request-stream send (isReqStream: true) must only enter request-stream handler.
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendId, new SendBody("inv-stream", 3, IsReqStream: true))
        );
        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.SendStreamEndId, new StreamEndBody("inv-stream"))
        );

        await Task.Delay(50, TestContext.Current.CancellationToken);

        Assert.Equal(2, Volatile.Read(ref unaryCalls));
        Assert.Equal(1, Volatile.Read(ref streamCalls));
    }

    [Fact]
    public async Task RequestStreamProducerError_EmitsChunksBeforeSendError_AndHandlerReceivesFault()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, int> definition = new("req-stream-send-error");
        InvalidOperationException producerError = new("producer exploded");
        List<string> observedFrameKinds = [];
        List<int> handlerObserved = [];
        Exception? handlerCaught = null;

        using var sendSub = context.Subscribe(
            definition.SendId,
            delivery =>
            {
                var body = Assert.IsType<SendBody>(delivery.eventa.body);
                Assert.True(body.IsReqStream);
                observedFrameKinds.Add($"send:{body.Content}");
                return Task.CompletedTask;
            }
        );
        using var sendErrorSub = context.Subscribe(
            definition.SendErrorId,
            delivery =>
            {
                var body = Assert.IsType<SendErrorBody>(delivery.eventa.body);
                Assert.Same(producerError, body.Content);
                observedFrameKinds.Add("send-error");
                return Task.CompletedTask;
            }
        );
        using var sendEndSub = context.Subscribe(
            definition.SendStreamEndId,
            _ =>
            {
                observedFrameKinds.Add("send-stream-end");
                return Task.CompletedTask;
            }
        );
        using var handler = context.RegisterInvokeHandler(
            definition,
            async (IAsyncEnumerable<int> request, CancellationToken ct) =>
            {
                try
                {
                    await foreach (var item in request.WithCancellation(ct))
                    {
                        handlerObserved.Add(item);
                    }
                }
                catch (Exception error)
                {
                    handlerCaught = error;
                    throw;
                }

                return "unreachable";
            }
        );

        async IAsyncEnumerable<int> FailingNumbers()
        {
            await Task.Yield();
            yield return 1;
            yield return 2;
            throw producerError;
        }

        var client = context.CreateInvokeClient(definition);
        var actual = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            client.InvokeAsync(FailingNumbers(), TestContext.Current.CancellationToken)
        );

        Assert.Same(producerError, actual);
        Assert.Same(producerError, handlerCaught);
        Assert.Equal([1, 2], handlerObserved);
        Assert.Equal(["send:1", "send:2", "send-error"], observedFrameKinds);
    }

    [Fact]
    public async Task RequestStream_TerminalFirstSendError_MaterializesHandlerAndAllowsRecoveryOrPropagation()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, int> recoverDef = new("terminal-first-send-error-recover");
        InvokeEventDefinition<string, int> propagateDef = new("terminal-first-send-error-propagate");
        InvalidOperationException expected = new("immediate producer failure");

        using var recoverHandler = context.RegisterInvokeHandler(
            recoverDef,
            async (IAsyncEnumerable<int> request, CancellationToken ct) =>
            {
                try
                {
                    await foreach (var _ in request.WithCancellation(ct)) { }
                    return "unexpected";
                }
                catch (InvalidOperationException error)
                {
                    return $"recovered:{error.Message}";
                }
            }
        );

        using var propagateHandler = context.RegisterInvokeHandler(
            propagateDef,
            async (IAsyncEnumerable<int> request, CancellationToken ct) =>
            {
                await foreach (var _ in request.WithCancellation(ct)) { }
                return "unexpected";
            }
        );

        async IAsyncEnumerable<int> ImmediateFailure()
        {
            await Task.Yield();
            throw expected;
#pragma warning disable CS0162
            yield break;
#pragma warning restore CS0162
        }

        var recovered = await context
            .CreateInvokeClient(recoverDef)
            .InvokeAsync(ImmediateFailure(), TestContext.Current.CancellationToken);
        Assert.Equal("recovered:immediate producer failure", recovered);

        var propagated = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            context.CreateInvokeClient(propagateDef).InvokeAsync(ImmediateFailure(), TestContext.Current.CancellationToken)
        );
        Assert.Same(expected, propagated);
    }

    [Fact]
    public async Task ResponseStream_EmptyStreamAndFailure_PreserveChunkBeforeTerminalOrdering()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, string> emptyDef = new("empty-response-stream");
        InvokeEventDefinition<int, string> partialFailDef = new("partial-fail-response-stream");
        InvalidOperationException streamFailure = new("mid-stream failure");

        using var emptyHandler = context.RegisterStreamHandler(
            emptyDef,
            static (string _, CancellationToken _) => EmptyAsync()
        );
        using var failHandler = context.RegisterStreamHandler(
            partialFailDef,
            (string _, CancellationToken _) => YieldThenThrowAsync(streamFailure)
        );

        List<int> emptyResults = [];
        await foreach (
            var item in context
                .CreateStreamClient(emptyDef)
                .InvokeAsync("req", TestContext.Current.CancellationToken)
        )
        {
            emptyResults.Add(item);
        }

        Assert.Empty(emptyResults);

        List<int> partialResults = [];
        var actual = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await foreach (
                var item in context
                    .CreateStreamClient(partialFailDef)
                    .InvokeAsync("req", TestContext.Current.CancellationToken)
            )
            {
                partialResults.Add(item);
            }
        });

        Assert.Same(streamFailure, actual);
        Assert.Equal([1, 2], partialResults);

        static async IAsyncEnumerable<int> EmptyAsync()
        {
            await Task.Yield();
            yield break;
        }

        static async IAsyncEnumerable<int> YieldThenThrowAsync(Exception error)
        {
            yield return 1;
            await Task.Yield();
            yield return 2;
            throw error;
        }
    }

    [Theory]
    [InlineData("Application/Vnd.Example+Binary; VERSION=1; PrOtOcOl=\"invoke\"")]
    [InlineData("application/example; ; a=1; protocol=\"\\i\\n\\v\\o\\k\\e\"; b=2;")]
    [InlineData("application/example;protocol=invoke")]
    public async Task ProtocolGating_WithSemanticProtocolInvokeMediaTypes_EnablesInvokeParsing(string contentType)
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> definition = new("semantic-media-type-valid");
        const string invokeId = "inv-media-valid";
        TaskCompletionSource<string> received = new(TaskCreationOptions.RunContinuationsAsynchronously);

        using var responseSub = context.Subscribe(
            definition.GetReceiveId(invokeId),
            delivery =>
            {
                if (delivery.eventa.body is ReceiveBody body && body.Content is string text)
                {
                    received.TrySetResult(text);
                }

                return Task.CompletedTask;
            }
        );
        using var handler = context.RegisterInvokeHandler(
            definition,
            static (string request, CancellationToken _) => Task.FromResult($"echo:{request}")
        );

        await context.EmitAsync(
            contentType,
            new EventMessage(definition.SendId, new SendBody(invokeId, "ok"))
        );

        var response = await received.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.Equal("echo:ok", response);
    }

    [Theory]
    [InlineData("application/example")]
    [InlineData("application/example; protocol=Invoke")]
    [InlineData("application/example; protocol=other")]
    [InlineData("application/example; xprotocol=invoke")]
    [InlineData("application/example; note=\"protocol=invoke\"")]
    [InlineData("application/example; protocol=other; protocol=invoke")]
    public async Task ProtocolGating_WithoutSemanticProtocolInvoke_TreatsDeliveryAsOrdinaryEvent(string contentType)
    {
        using EventContext context = new();
        InvokeEventDefinition<object?, object?> definition = new("semantic-media-type-ordinary");
        var handlerCalls = 0;
        List<object?> ordinaryBodies = [];
        UninspectableBody opaqueBody = new();
        SendBody invokeShapedBody = new("inv-ordinary", "ignored");

        using var ordinarySub = context.Subscribe(
            definition.SendId,
            delivery =>
            {
                ordinaryBodies.Add(delivery.eventa.body);
                return Task.CompletedTask;
            }
        );
        using var handler = context.RegisterInvokeHandler(
            definition,
            (object? _, CancellationToken _) =>
            {
                Interlocked.Increment(ref handlerCalls);
                return Task.FromResult<object?>("nope");
            }
        );

        await context.EmitAsync(contentType, new EventMessage(definition.SendId, opaqueBody));
        await context.EmitAsync(contentType, new EventMessage(definition.SendId, invokeShapedBody));

        await Task.Delay(50, TestContext.Current.CancellationToken);

        Assert.Equal(2, ordinaryBodies.Count);
        Assert.Same(opaqueBody, ordinaryBodies[0]);
        Assert.Same(invokeShapedBody, ordinaryBodies[1]);
        Assert.Equal(0, Volatile.Read(ref handlerCalls));
    }

    [Fact]
    public async Task DynamicAndBodyInvokeIdConflict_IsIgnoredLocally_WhileGenericCoreAndRelayDoNotInspectIt()
    {
        using EventContext local = new();
        using EventContext relayTarget = new();
        InvokeEventDefinition<string, string> definition = new("id-conflict");
        TaskCompletionSource<string> capturedInvokeId = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Delivery? relayed = null;

        using var sendWatcher = local.Subscribe(
            definition.SendId,
            delivery =>
            {
                var sendBody = Assert.IsType<SendBody>(delivery.eventa.body);
                capturedInvokeId.TrySetResult(sendBody.InvokeId);
                return Task.CompletedTask;
            }
        );

        var client = local.CreateInvokeClient(definition);
        var pending = client.InvokeAsync("request", TestContext.Current.CancellationToken);

        var invokeId = await capturedInvokeId.Task.WaitAsync(
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken
        );

        using var relaySub = relayTarget.Subscribe(
            definition.GetReceiveId(invokeId),
            delivery =>
            {
                relayed = delivery;
                return Task.CompletedTask;
            }
        );

        // Construct a Delivery whose dynamic event ID matches invokeId, but body.InvokeId mismatches.
        var mismatchedReceive = Delivery.Create(
            InvokeContentType,
            new EventMessage(definition.GetReceiveId(invokeId), new ReceiveBody("wrong-id", "bad"))
        );
        var mismatchedError = Delivery.Create(
            InvokeContentType,
            new EventMessage(
                definition.GetReceiveErrorId(invokeId),
                new ReceiveErrorBody("wrong-id", new ErrorContent(new InvalidOperationException("bad")))
            )
        );

        // Generic Core and transparent relay accept and forward without inspecting Invoke correlation.
        await local.AcceptAsync(mismatchedReceive);
        await relayTarget.AcceptAsync(mismatchedReceive.Forward());
        await local.AcceptAsync(mismatchedError);

        Assert.NotNull(relayed);
        Assert.Same(mismatchedReceive.eventa, relayed.eventa);
        Assert.Equal(Delivery.DefaultHopsRemaining - 1, relayed.hopsRemaining);
        Assert.False(pending.IsCompleted);

        // Properly correlated response still settles the pending invocation.
        await local.EmitAsync(
            InvokeContentType,
            new EventMessage(definition.GetReceiveId(invokeId), new ReceiveBody(invokeId, "good"))
        );

        var result = await pending.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.Equal("good", result);
    }

    [Fact]
    public async Task InvokeBoundary_PreservesOpaqueBinaryDataAndDoesNotImplicitlyDecodeBusinessPayloads()
    {
        using EventContext context = new();
        InvokeEventDefinition<BinaryData, BinaryData> opaqueDef = new("opaque-binary-invoke");
        BinaryData requestBytes = new("{\"name\":\"alice\"}"u8.ToArray(), "not/authoritative");
        BinaryData responseBytes = new("{\"ok\":true}"u8.ToArray(), "also/not-authoritative");

        using var opaqueHandler = context.RegisterInvokeHandler(
            opaqueDef,
            (BinaryData req, CancellationToken _) =>
            {
                Assert.Same(requestBytes, req);
                return Task.FromResult(responseBytes);
            }
        );

        var actualResponse = await context
            .CreateInvokeClient(opaqueDef)
            .InvokeAsync(requestBytes, TestContext.Current.CancellationToken);
        Assert.Same(responseBytes, actualResponse);

        // A CLR-typed handler must not invoke an implicit JSON/business codec on BinaryData.
        InvokeEventDefinition<TypedPayload, TypedPayload> typedDef = new("no-implicit-codec");
        const string invokeId = "inv-no-codec";
        TaskCompletionSource<ReceiveErrorBody> errorReceived = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        using var errorSub = context.Subscribe(
            typedDef.GetReceiveErrorId(invokeId),
            delivery =>
            {
                if (delivery.eventa.body is ReceiveErrorBody body)
                {
                    errorReceived.TrySetResult(body);
                }

                return Task.CompletedTask;
            }
        );
        using var typedHandler = context.RegisterInvokeHandler(
            typedDef,
            static (TypedPayload req, CancellationToken _) => Task.FromResult(req)
        );

        await context.EmitAsync(
            "application/json; protocol=invoke",
            new EventMessage(typedDef.SendId, new SendBody(invokeId, requestBytes))
        );

        var errorBody = await errorReceived.Task.WaitAsync(
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken
        );
        Assert.IsType<InvalidOperationException>(errorBody.Content.Error);
    }

    [Fact]
    public async Task NonExceptionOpaqueErrorPayloads_FaultCallerWithoutInspectingOpaqueObject()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> definition = new("opaque-error");
        UninspectableBody opaqueError = new();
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

        var pending = context
            .CreateInvokeClient(definition)
            .InvokeAsync("req", TestContext.Current.CancellationToken);

        var invokeId = await capturedInvokeId.Task.WaitAsync(
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken
        );

        await context.EmitAsync(
            InvokeContentType,
            new EventMessage(
                definition.GetReceiveErrorId(invokeId),
                new ReceiveErrorBody(invokeId, new ErrorContent(opaqueError))
            )
        );

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            pending.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken)
        );
    }

    [Fact]
    public async Task BidirectionalStream_WithRequestProducerError_EmitsSendErrorAndFaultsResponseStream()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("bidi-send-error");
        InvalidOperationException expected = new("bidi producer error");
        List<int> responses = [];

        using var handler = context.RegisterStreamHandler(
            definition,
            static (IAsyncEnumerable<int> request, CancellationToken ct) => EchoStreamAsync(request, ct)
        );

        async IAsyncEnumerable<int> FailingRequests()
        {
            yield return 1;
            await Task.Yield();
            yield return 2;
            throw expected;
        }

        var actual = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await foreach (
                var value in context
                    .CreateStreamClient(definition)
                    .InvokeAsync(FailingRequests(), TestContext.Current.CancellationToken)
            )
            {
                responses.Add(value);
            }
        });

        Assert.Same(expected, actual);
        Assert.Equal([1, 2], responses);

        static async IAsyncEnumerable<int> EchoStreamAsync(
            IAsyncEnumerable<int> request,
            [EnumeratorCancellation] CancellationToken ct
        )
        {
            await foreach (var item in request.WithCancellation(ct))
            {
                yield return item;
            }
        }
    }

    private static async IAsyncEnumerable<int> Numbers(params int[] values)
    {
        foreach (var value in values)
        {
            await Task.Yield();
            yield return value;
        }
    }

    private sealed record TypedPayload(string Name);

    private sealed class UninspectableBody
    {
        public override string ToString() => throw new InvalidOperationException("Invoke must not format opaque bodies.");
        public override int GetHashCode() => throw new InvalidOperationException("Invoke must not hash opaque bodies.");
        public override bool Equals(object? obj) =>
            throw new InvalidOperationException("Invoke must not compare opaque bodies.");
    }
}
