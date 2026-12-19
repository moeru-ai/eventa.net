using Eventa.Protocol.Invoke;

namespace Eventa.Internal.Invoke;

/// <summary>
/// Holds per-invocation state and buffered request chunks for a request-stream handler.
/// </summary>
internal sealed class RequestStreamHandlerInvocationState<TRequest>(string invokeId)
    : HandlerInvocationState(invokeId)
{
    /// <summary>
    /// Gets the signal queue that delivers request-stream chunks and terminals to the handler.
    /// </summary>
    public AsyncSignalQueue<TRequest> Requests { get; } = new();

    /// <inheritdoc />
    protected override void OnAborted()
    {
        // Publish cancellation before faulting the queue so handler cancellation filters
        // observing the queue fault already see CancellationToken.IsCancellationRequested == true.
        Requests.Fault(new OperationCanceledException(CancellationToken));
    }
}

/// <summary>
/// Handles Invoke protocol deliveries for request-stream handlers across send chunks,
/// <c>send-stream-end</c>, <c>send-error</c>, and <c>send-abort</c>.
/// </summary>
internal sealed class RequestStreamHandlerSlot<TResponse, TRequest>
    : HandlerSlotBase<RequestStreamHandlerInvocationState<TRequest>, TResponse, TRequest>
{
    private readonly Func<
        HandlerSession<TResponse, TRequest>,
        IAsyncEnumerable<TRequest>,
        CancellationToken,
        Task
    > _execute;

    /// <summary>
    /// Initializes a request-stream handler slot and subscribes to all four request-side channels.
    /// </summary>
    /// <param name="context">The owning event context.</param>
    /// <param name="definition">The invoke contract definition.</param>
    /// <param name="execute">The callback that executes the handler and emits its response.</param>
    /// <param name="onIdle">Callback invoked when the retired slot becomes idle.</param>
    public RequestStreamHandlerSlot(
        IEventContext context,
        InvokeEventDefinition<TResponse, TRequest> definition,
        Func<
            HandlerSession<TResponse, TRequest>,
            IAsyncEnumerable<TRequest>,
            CancellationToken,
            Task
        > execute,
        Action<IHandlerSlot> onIdle
    ) : base(context, definition, onIdle)
    {
        _execute = execute;
        InitializeSubscriptions(
            [
                context.Subscribe(definition.SendId, OnSendAsync),
                context.Subscribe(definition.SendStreamEndId, OnSendStreamEndAsync),
                context.Subscribe(definition.SendErrorId, OnSendErrorAsync),
                context.Subscribe(definition.SendAbortId, OnSendAbortAsync),
            ]
        );
    }

    /// <summary>
    /// Processes an incoming <c>{tag}-send</c> request-stream chunk (<c>isReqStream: true</c>),
    /// routing continuations to existing state or materializing a new invocation when admitted.
    /// </summary>
    /// <param name="delivery">The incoming delivery.</param>
    /// <returns>A completed task.</returns>
    private Task OnSendAsync(Delivery delivery)
    {
        if (!InvokeProtocol.TryParseSend(delivery, out var body)) return Task.CompletedTask;
        if (body.IsReqStream != true) return Task.CompletedTask;

        RequestStreamHandlerInvocationState<TRequest>? created = null;
        lock (Sync)
        {
            if (!TryGetActiveLocked(body.InvokeId, out var state))
            {
                if (!CanMaterializeNewLocked(body.InvokeId)) return Task.CompletedTask;

                state = new RequestStreamHandlerInvocationState<TRequest>(body.InvokeId);
                TrackActiveLocked(state);
                created = state;
            }

            // Enqueue under the slot lock (AsyncSignalQueue has AllowSynchronousContinuations = false)
            // so arrival order is preserved even before the handler begins executing.
            if (InvokeProtocol.TryExtractTypedContent(body.Content, out TRequest chunk))
            {
                state!.Requests.TryWrite(chunk);
            }
            else
            {
                state!.Requests.Fault(
                    new InvalidOperationException(
                        $"Invoke request-stream chunk could not be projected to '{typeof(TRequest)}' without an application codec."
                    )
                );
            }
        }

        if (created is not null)
        {
            created.ArmContextCancellation(Context.CancellationToken);
            _ = RunAsync(created);
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// Processes an incoming <c>{tag}-send-stream-end</c> delivery, supporting both active
    /// request streams and zero-chunk terminal-first streams.
    /// </summary>
    /// <param name="delivery">The incoming delivery.</param>
    /// <returns>A completed task.</returns>
    private Task OnSendStreamEndAsync(Delivery delivery)
    {
        if (!InvokeProtocol.TryParseSendStreamEnd(delivery, out var body))
        {
            return Task.CompletedTask;
        }

        RequestStreamHandlerInvocationState<TRequest>? created = null;
        lock (Sync)
        {
            if (!TryGetActiveLocked(body.InvokeId, out var state))
            {
                if (!CanMaterializeNewLocked(body.InvokeId)) return Task.CompletedTask;

                // Zero-chunk / terminal-first request streams are valid under normal correlation.
                state = new RequestStreamHandlerInvocationState<TRequest>(body.InvokeId);
                TrackActiveLocked(state);
                created = state;
            }

            state!.Requests.Complete();
        }

        if (created is not null)
        {
            created.ArmContextCancellation(Context.CancellationToken);
            _ = RunAsync(created);
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// Processes an incoming <c>{tag}-send-error</c> delivery, faulting either an active
    /// request stream or a newly materialized terminal-first request stream.
    /// </summary>
    /// <param name="delivery">The incoming delivery.</param>
    /// <returns>A completed task.</returns>
    private Task OnSendErrorAsync(Delivery delivery)
    {
        if (!InvokeProtocol.TryParseSendError(delivery, out var body))
        {
            return Task.CompletedTask;
        }

        var error = InvokeProtocol.ToException(body.Content);
        RequestStreamHandlerInvocationState<TRequest>? created = null;
        lock (Sync)
        {
            if (!TryGetActiveLocked(body.InvokeId, out var state))
            {
                if (!CanMaterializeNewLocked(body.InvokeId)) return Task.CompletedTask;

                // Terminal-first send-error request streams are valid under normal correlation.
                state = new RequestStreamHandlerInvocationState<TRequest>(body.InvokeId);
                TrackActiveLocked(state);
                created = state;
            }

            state!.Requests.Fault(error);
        }

        if (created is not null)
        {
            created.ArmContextCancellation(Context.CancellationToken);
            _ = RunAsync(created);
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// Processes an incoming <c>{tag}-send-abort</c> delivery.
    /// </summary>
    /// <param name="delivery">The incoming delivery.</param>
    /// <returns>A completed task.</returns>
    private Task OnSendAbortAsync(Delivery delivery)
    {
        HandleSendAbort(delivery);
        return Task.CompletedTask;
    }

    /// <summary>
    /// Executes the request-stream handler for <paramref name="state"/>, converting non-canceled
    /// failures into <c>receive-error</c> deliveries and cleaning up invocation state on exit.
    /// </summary>
    /// <param name="state">The materialized request-stream invocation state.</param>
    /// <returns>A task representing the handler lifecycle.</returns>
    private async Task RunAsync(RequestStreamHandlerInvocationState<TRequest> state)
    {
        HandlerSession<TResponse, TRequest> session = new(Context, Definition, state.InvokeId);

        try
        {
            if (state.IsCancellationRequested) return;

            await _execute(
                session,
                state.Requests.ReadAll(respectConsumerCancellation: false),
                state.CancellationToken
            ).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (state.IsCancellationRequested) { return; }
        catch (Exception error)
        {
            if (state.IsCancellationRequested) return;

            await session.EmitReceiveErrorAsync(error, state.CancellationToken).ConfigureAwait(false);
        }
        finally
        {
            CompleteInvocation(state);
        }
    }
}
