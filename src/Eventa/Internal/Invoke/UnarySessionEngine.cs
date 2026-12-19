namespace Eventa.Internal.Invoke;

/// <summary>
/// Projects the shared Invoke session lifecycle onto a single terminal <see cref="Task{TResult}"/>.
/// </summary>
internal sealed class UnarySessionEngine<TResponse, TRequest>(
    IEventContext context,
    InvokeEventDefinition<TResponse, TRequest> definition,
    SendDispatchMode sendDispatchMode,
    Func<string, CancellationToken, Task> sendRequest,
    CancellationToken cancellationToken
) : SessionEngine<TResponse, TRequest>(context, definition, sendDispatchMode, sendRequest, cancellationToken)
{
    private readonly TaskCompletionSource<TResponse> _completion = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );

    /// <summary>
    /// Starts the unary Invoke session and returns the task that settles on the first valid
    /// correlated response or error, explicit cancellation, or context death.
    /// </summary>
    /// <returns>A task representing the unary invocation result.</returns>
    public Task<TResponse> Run()
    {
        if (Context.CancellationToken.IsCancellationRequested)
        {
            AbortFromContextDeath();
            return _completion.Task;
        }

        SubscribeToReceive(CompleteSuccessfully, CompleteFaulted);
        SubscribeToReceiveError(CompleteFaulted);
        TryStart(AbortFromContextDeath, AbortFromClient, CompleteFaulted);
        return _completion.Task;
    }

    /// <summary>
    /// Settles the unary invocation successfully with the first correlated response value.
    /// </summary>
    /// <param name="response">The correlated response payload.</param>
    private void CompleteSuccessfully(TResponse response)
    {
        Finish(emitAbort: false, () => _completion.TrySetResult(response));
    }

    /// <summary>
    /// Faults the unary invocation with a correlated error, content mismatch, or local send failure.
    /// </summary>
    /// <param name="error">The failure exception.</param>
    private void CompleteFaulted(Exception error)
    {
        Finish(emitAbort: false, () => _completion.TrySetException(error));
    }

    /// <summary>
    /// Ends the unary invocation on Context death without emitting a remote abort frame.
    /// </summary>
    private void AbortFromContextDeath()
    {
        Finish(emitAbort: false, () => _completion.TrySetCanceled(Context.CancellationToken));
    }

    /// <summary>
    /// Cancels the unary invocation from the caller token and emits <c>{tag}-send-abort</c>.
    /// </summary>
    private void AbortFromClient()
    {
        Finish(emitAbort: true, () => _completion.TrySetCanceled(CancellationToken));
    }
}
