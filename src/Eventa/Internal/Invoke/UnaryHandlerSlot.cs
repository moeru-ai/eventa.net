using Eventa.Protocol.Invoke;

namespace Eventa.Internal.Invoke;

/// <summary>
/// Holds per-invocation state for a unary-request handler.
/// </summary>
internal sealed class UnaryHandlerInvocationState(string invokeId) : HandlerInvocationState(invokeId);

/// <summary>
/// Handles Invoke protocol deliveries for unary-request handlers.
/// </summary>
internal sealed class UnaryHandlerSlot<TResponse, TRequest>
    : HandlerSlotBase<UnaryHandlerInvocationState, TResponse, TRequest>
{
    private readonly Func<HandlerSession<TResponse, TRequest>, TRequest, CancellationToken, Task> _execute;

    /// <summary>
    /// Initializes a unary-request handler slot and subscribes to send and abort events.
    /// </summary>
    /// <param name="context">The owning event context.</param>
    /// <param name="definition">The invoke contract definition.</param>
    /// <param name="execute">The callback that executes the handler and emits its response.</param>
    /// <param name="onIdle">Callback invoked when the retired slot becomes idle.</param>
    public UnaryHandlerSlot(
        IEventContext context,
        InvokeEventDefinition<TResponse, TRequest> definition,
        Func<HandlerSession<TResponse, TRequest>, TRequest, CancellationToken, Task> execute,
        Action<IHandlerSlot> onIdle
    ) : base(context, definition, onIdle)
    {
        _execute = execute;
        InitializeSubscriptions(
            [
                context.Subscribe(definition.SendId, OnSendAsync),
                context.Subscribe(definition.SendAbortId, OnSendAbortAsync),
            ]
        );
    }

    /// <summary>
    /// Processes an incoming <c>{tag}-send</c> delivery and materializes a unary invocation when admitted.
    /// </summary>
    /// <param name="delivery">The incoming delivery.</param>
    /// <returns>A completed task once admission and async dispatch have been initiated.</returns>
    private Task OnSendAsync(Delivery delivery)
    {
        if (!InvokeProtocol.TryParseSend(delivery, out var body)) return Task.CompletedTask;
        if (body.IsReqStream == true) return Task.CompletedTask;

        UnaryHandlerInvocationState state;
        lock (Sync)
        {
            if (TryGetActiveLocked(body.InvokeId, out _) || !CanMaterializeNewLocked(body.InvokeId))
            {
                return Task.CompletedTask;
            }

            state = new UnaryHandlerInvocationState(body.InvokeId);
            TrackActiveLocked(state);
        }

        state.ArmContextCancellation(Context.CancellationToken);
        _ = RunAsync(state, body.Content);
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
    /// Executes the unary handler for <paramref name="state"/>, converting non-canceled failures
    /// into <c>receive-error</c> deliveries and cleaning up invocation state on exit.
    /// </summary>
    /// <param name="state">The materialized invocation state.</param>
    /// <param name="rawContent">The opaque request content carried in the send body.</param>
    /// <returns>A task representing the handler lifecycle.</returns>
    private async Task RunAsync(UnaryHandlerInvocationState state, object? rawContent)
    {
        HandlerSession<TResponse, TRequest> session = new(Context, Definition, state.InvokeId);

        try
        {
            if (state.IsCancellationRequested) return;

            if (!InvokeProtocol.TryExtractTypedContent(rawContent, out TRequest request))
            {
                throw new InvalidOperationException(
                    $"Invoke request content could not be projected to '{typeof(TRequest)}' without an application codec."
                );
            }

            await _execute(session, request, state.CancellationToken).ConfigureAwait(false);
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
