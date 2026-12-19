namespace Eventa.Internal.Invoke;

/// <summary>
/// Projects the shared Invoke session lifecycle onto a buffered <see cref="IAsyncEnumerable{T}"/>.
/// </summary>
internal sealed class StreamSessionEngine<TResponse, TRequest>(
    IEventContext context,
    InvokeEventDefinition<TResponse, TRequest> definition,
    SendDispatchMode sendDispatchMode,
    Func<string, CancellationToken, Task> sendRequest,
    CancellationToken cancellationToken
) : SessionEngine<TResponse, TRequest>(context, definition, sendDispatchMode, sendRequest, cancellationToken)
{
    private readonly AsyncSignalQueue<TResponse> _responses = new();

    /// <summary>
    /// Starts the streaming Invoke session and returns an async sequence yielding correlated chunks
    /// in arrival order until the first valid terminal, explicit cancellation, or context death.
    /// </summary>
    /// <returns>An async sequence of response items for this invocation.</returns>
    public IAsyncEnumerable<TResponse> Run()
    {
        if (Context.CancellationToken.IsCancellationRequested)
        {
            AbortFromContextDeath();
            return _responses.ReadAll(onDispose: NoopOnDisposeAsync);
        }

        SubscribeToReceive(response => _responses.TryWrite(response), Fault);
        SubscribeToReceiveError(Fault);
        SubscribeToReceiveStreamEnd(Complete);

        var isActive = TryStart(AbortFromContextDeath, AbortFromClient, Fault);
        return _responses.ReadAll(onDispose: isActive ? AbortOnDisposeAsync : NoopOnDisposeAsync);
    }

    /// <summary>
    /// Completes the response stream normally upon observing the first valid <c>receive-stream-end</c>.
    /// </summary>
    private void Complete()
    {
        FinishStream(error: null, emitAbort: false);
    }

    /// <summary>
    /// Faults the response stream upon observing the first valid <c>receive-error</c>, content
    /// mismatch, or local send failure.
    /// </summary>
    /// <param name="error">The terminal failure exception.</param>
    private void Fault(Exception error)
    {
        FinishStream(error, emitAbort: false);
    }

    /// <summary>
    /// Ends the response stream on Context death without emitting a remote abort frame.
    /// </summary>
    private void AbortFromContextDeath()
    {
        FinishStream(new OperationCanceledException(Context.CancellationToken), emitAbort: false);
    }

    /// <summary>
    /// Cancels the response stream from the caller token and emits <c>{tag}-send-abort</c>.
    /// </summary>
    private void AbortFromClient()
    {
        FinishStream(new OperationCanceledException(CancellationToken), emitAbort: true);
    }

    /// <summary>
    /// Completes or faults the buffered response queue and optionally emits <c>{tag}-send-abort</c>.
    /// </summary>
    /// <param name="error">The terminal error, or <see langword="null"/> for normal completion.</param>
    /// <param name="emitAbort">Whether to emit <c>{tag}-send-abort</c>.</param>
    private void FinishStream(Exception? error, bool emitAbort)
    {
        Finish(emitAbort, () =>
        {
            if (error is null)
            {
                _responses.Complete();
            }
            else
            {
                _responses.Fault(error);
            }
        });
    }

    /// <summary>
    /// Cleans up and emits <c>{tag}-send-abort</c> when the consumer disposes enumeration before a
    /// terminal frame settles the stream.
    /// </summary>
    /// <returns>A completed <see cref="ValueTask"/>.</returns>
    private ValueTask AbortOnDisposeAsync()
    {
        FinishStream(error: null, emitAbort: true);
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Performs no operation on enumerator disposal when the session already settled prior to exposure.
    /// </summary>
    /// <returns>A completed <see cref="ValueTask"/>.</returns>
    private static ValueTask NoopOnDisposeAsync()
    {
        return ValueTask.CompletedTask;
    }
}
