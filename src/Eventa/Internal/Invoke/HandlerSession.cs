using Eventa.Protocol.Invoke;

namespace Eventa.Internal.Invoke;

/// <summary>
/// Emits correlated dynamic response frames for one handler execution while strictly preserving
/// chunk-before-own-terminal ordering.
/// </summary>
internal sealed class HandlerSession<TResponse, TRequest>(
    IEventContext context,
    InvokeEventDefinition<TResponse, TRequest> definition,
    string invokeId
)
{
    /// <summary>
    /// Emits a single correlated <c>{tag}-receive-{invokeId}</c> delivery if the invocation has
    /// not been canceled.
    /// </summary>
    /// <param name="response">The response payload produced by the handler.</param>
    /// <param name="cancellationToken">The invocation cancellation token.</param>
    /// <returns>A task that completes when the emission finishes.</returns>
    public Task EmitReceiveIfActiveAsync(TResponse response, CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested) return Task.CompletedTask;

        return TryEmitAsync(definition.GetReceiveId(invokeId), new ReceiveBody(invokeId, response));
    }

    /// <summary>
    /// Enumerates <paramref name="responses"/> sequentially, emitting each chunk before the
    /// final <c>{tag}-receive-stream-end-{invokeId}</c> delivery unless canceled.
    /// </summary>
    /// <param name="responses">The async response sequence yielded by the handler.</param>
    /// <param name="cancellationToken">The invocation cancellation token.</param>
    /// <returns>A task that completes after all chunks and the stream-end frame have been emitted.</returns>
    public async Task ForwardStreamResponsesAsync(
        IAsyncEnumerable<TResponse> responses,
        CancellationToken cancellationToken
    )
    {
        if (cancellationToken.IsCancellationRequested) return;

        await foreach (var item in responses.WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            if (cancellationToken.IsCancellationRequested) return;

            await TryEmitAsync(
                definition.GetReceiveId(invokeId),
                new ReceiveBody(invokeId, item)
            ).ConfigureAwait(false);
        }

        if (cancellationToken.IsCancellationRequested) return;

        await TryEmitAsync(
            definition.GetReceiveStreamEndId(invokeId),
            new StreamEndBody(invokeId)
        ).ConfigureAwait(false);
    }

    /// <summary>
    /// Emits a correlated <c>{tag}-receive-error-{invokeId}</c> delivery with nested
    /// <see cref="ErrorContent"/> if the invocation has not been canceled.
    /// </summary>
    /// <param name="error">The handler exception to report.</param>
    /// <param name="cancellationToken">The invocation cancellation token.</param>
    /// <returns>A task that completes when the error delivery finishes.</returns>
    public Task EmitReceiveErrorAsync(Exception error, CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested) return Task.CompletedTask;

        return TryEmitAsync(
            definition.GetReceiveErrorId(invokeId),
            new ReceiveErrorBody(invokeId, new ErrorContent(error))
        );
    }

    /// <summary>
    /// Awaits an Invoke response emission while isolating external listener faults so they
    /// neither convert into handler errors nor leak as unobserved task exceptions.
    /// </summary>
    /// <param name="eventId">The dynamic response event identifier.</param>
    /// <param name="body">The Invoke control body to emit.</param>
    /// <returns>A task that completes once the emission settles.</returns>
    private async Task TryEmitAsync(string eventId, object body)
    {
        try
        {
            await InvokeProtocol.EmitAsync(context, eventId, body).ConfigureAwait(false);
        }
        catch
        {
            // External listener failures on response delivery must not become handler failures
            // or unobserved task exceptions.
        }
    }
}
