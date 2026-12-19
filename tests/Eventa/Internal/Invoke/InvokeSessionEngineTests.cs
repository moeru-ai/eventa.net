using Eventa.Internal.Invoke;
using Eventa.Protocol.Invoke;

namespace Eventa.Tests;

public class InvokeSessionEngineTests
{
    [Fact]
    public async Task UnaryRun_WhenInlineSendThrows_FaultsTaskWithoutEmittingAbort()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("engine-inline-unary-send-fault");
        var abortCount = 0;
        InvalidOperationException expected = new("send failed");

        using var _ = context.Subscribe(
            definition.SendAbortId,
            _ =>
            {
                Interlocked.Increment(ref abortCount);
                return Task.CompletedTask;
            }
        );

        UnarySessionEngine<int, int> engine = new(
            context,
            definition,
            SendDispatchMode.InlineAfterCancellationArmed,
            (_, _) => Task.FromException(expected),
            CancellationToken.None
        );

        var actual = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await engine.Run().WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken)
        );

        Assert.Same(expected, actual);
        Assert.Equal(0, Volatile.Read(ref abortCount));
    }

    [Fact]
    public async Task UnaryRun_WhenQueuedSendThrows_FaultsTaskWithoutEmittingAbort()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("engine-queued-unary-send-fault");
        var abortCount = 0;
        InvalidOperationException expected = new("queued send failed");

        using var _ = context.Subscribe(
            definition.SendAbortId,
            _ =>
            {
                Interlocked.Increment(ref abortCount);
                return Task.CompletedTask;
            }
        );

        UnarySessionEngine<int, int> engine = new(
            context,
            definition,
            SendDispatchMode.QueueOnThreadPool,
            async (_, _) =>
            {
                await Task.Yield();
                throw expected;
            },
            CancellationToken.None
        );

        var actual = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await engine.Run().WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken)
        );

        Assert.Same(expected, actual);
        Assert.Equal(0, Volatile.Read(ref abortCount));
    }

    [Fact]
    public async Task StreamRun_WhenInlineSendThrows_FaultsStreamWithoutEmittingAbort()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("engine-inline-stream-send-fault");
        var abortCount = 0;
        InvalidOperationException expected = new("stream send failed");

        using var _ = context.Subscribe(
            definition.SendAbortId,
            _ =>
            {
                Interlocked.Increment(ref abortCount);
                return Task.CompletedTask;
            }
        );

        StreamSessionEngine<int, int> engine = new(
            context,
            definition,
            SendDispatchMode.InlineAfterCancellationArmed,
            (_, _) => Task.FromException(expected),
            CancellationToken.None
        );

        var actual = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await DrainAsync(engine.Run()).WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken)
        );

        Assert.Same(expected, actual);
        Assert.Equal(0, Volatile.Read(ref abortCount));
    }

    [Fact]
    public async Task StreamRun_WhenQueuedSendThrows_FaultsStreamWithoutEmittingAbort()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("engine-queued-stream-send-fault");
        var abortCount = 0;
        InvalidOperationException expected = new("queued stream send failed");

        using var _ = context.Subscribe(
            definition.SendAbortId,
            _ =>
            {
                Interlocked.Increment(ref abortCount);
                return Task.CompletedTask;
            }
        );

        StreamSessionEngine<int, int> engine = new(
            context,
            definition,
            SendDispatchMode.QueueOnThreadPool,
            async (_, _) =>
            {
                await Task.Yield();
                throw expected;
            },
            CancellationToken.None
        );

        var actual = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await DrainAsync(engine.Run()).WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken)
        );

        Assert.Same(expected, actual);
        Assert.Equal(0, Volatile.Read(ref abortCount));
    }

    [Fact]
    public async Task ContextDispose_EndsPendingUnaryInvokeWithoutEmittingAbort()
    {
        EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("context-death-unary");
        var abortCount = 0;

        using var _ = context.Subscribe(
            definition.SendAbortId,
            _ =>
            {
                Interlocked.Increment(ref abortCount);
                return Task.CompletedTask;
            }
        );

        var client = context.CreateInvokeClient(definition);
        var pending = client.InvokeAsync(1, CancellationToken.None);

        context.Dispose();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await pending.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken)
        );

        Assert.Equal(0, Volatile.Read(ref abortCount));
    }

    [Fact]
    public async Task ContextDispose_EndsActiveStreamInvokeWithoutEmittingAbort()
    {
        EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("context-death-stream");
        var abortCount = 0;

        using var _ = context.Subscribe(
            definition.SendAbortId,
            _ =>
            {
                Interlocked.Increment(ref abortCount);
                return Task.CompletedTask;
            }
        );

        var client = context.CreateStreamClient(definition);
        var stream = client.InvokeAsync(1, CancellationToken.None);
        var pending = DrainAsync(stream);

        context.Dispose();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await pending.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken)
        );

        Assert.Equal(0, Volatile.Read(ref abortCount));
    }

    private static async Task DrainAsync<T>(IAsyncEnumerable<T> stream)
    {
        await foreach (var _ in stream.WithCancellation(TestContext.Current.CancellationToken)) { }
    }
}
