using Eventa.Protocol.Invoke;

namespace Eventa.Internal.Invoke;

/// <summary>
/// Pumps an <see cref="IAsyncEnumerable{T}"/> request stream sequentially into Invoke control
/// deliveries, emitting <c>isReqStream: true</c> on every chunk followed by either
/// <c>send-stream-end</c> or <c>send-error</c>.
/// </summary>
internal static class RequestStreamPump
{
    /// <summary>
    /// Enumerates <paramref name="request"/> and emits each item as a request-stream chunk followed
    /// by <c>send-stream-end</c> on normal completion or <c>send-error</c> on producer failure.
    /// </summary>
    /// <typeparam name="TResponse">The response payload type of the invoke contract.</typeparam>
    /// <typeparam name="TRequest">The request payload type yielded by the caller stream.</typeparam>
    /// <param name="context">The context used to emit Invoke protocol deliveries.</param>
    /// <param name="definition">The invoke contract defining send, error, and stream-end event ids.</param>
    /// <param name="invokeId">The invocation identifier assigned to this session.</param>
    /// <param name="request">The caller's asynchronous request sequence.</param>
    /// <param name="requestCancellationToken">The token that stops pumping when the session ends.</param>
    /// <returns>A task that completes once the request stream finishes pumping or stops.</returns>
    public static async Task PumpAsync<TResponse, TRequest>(
        IEventContext context,
        InvokeEventDefinition<TResponse, TRequest> definition,
        string invokeId,
        IAsyncEnumerable<TRequest> request,
        CancellationToken requestCancellationToken
    )
    {
        if (requestCancellationToken.IsCancellationRequested) return;

        IAsyncEnumerator<TRequest> enumerator;
        try
        {
            enumerator = request.GetAsyncEnumerator(requestCancellationToken);
        }
        catch (OperationCanceledException) when (requestCancellationToken.IsCancellationRequested)
        {
            return;
        }
        catch (Exception producerError)
        {
            if (requestCancellationToken.IsCancellationRequested) return;

            await InvokeProtocol.EmitAsync(
                context,
                definition.SendErrorId,
                new SendErrorBody(invokeId, producerError)
            ).ConfigureAwait(false);
            return;
        }

        await using (enumerator.ConfigureAwait(false))
        {
            while (true)
            {
                TRequest item;
                try
                {
                    if (!await enumerator.MoveNextAsync().ConfigureAwait(false)) break;

                    item = enumerator.Current;
                }
                catch (OperationCanceledException) when (requestCancellationToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception producerError)
                {
                    if (requestCancellationToken.IsCancellationRequested) return;

                    await InvokeProtocol.EmitAsync(
                        context,
                        definition.SendErrorId,
                        new SendErrorBody(invokeId, producerError)
                    ).ConfigureAwait(false);
                    return;
                }

                if (requestCancellationToken.IsCancellationRequested) return;

                await InvokeProtocol.EmitAsync(
                    context,
                    definition.SendId,
                    new SendBody(invokeId, item, IsReqStream: true)
                ).ConfigureAwait(false);
            }
        }

        if (requestCancellationToken.IsCancellationRequested) return;

        await InvokeProtocol.EmitAsync(
            context,
            definition.SendStreamEndId,
            new StreamEndBody(invokeId)
        ).ConfigureAwait(false);
    }
}
