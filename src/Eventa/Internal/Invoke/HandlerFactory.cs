namespace Eventa.Internal.Invoke;

/// <summary>
/// Wires the four supported handler shapes onto the Delivery-based Invoke protocol:
/// unary request or request stream, each with unary or streamed responses.
/// </summary>
internal static class HandlerFactory
{
    /// <summary>
    /// Creates a handler slot for a unary-request, unary-response Invoke handler.
    /// </summary>
    /// <typeparam name="TResponse">The response payload type returned by the handler.</typeparam>
    /// <typeparam name="TRequest">The request payload type accepted by the handler.</typeparam>
    /// <param name="context">The context receiving Invoke protocol deliveries.</param>
    /// <param name="definition">The invoke contract supplying protocol event identifiers.</param>
    /// <param name="handler">The unary handler delegate.</param>
    /// <param name="onIdle">Callback invoked when a retired slot finishes its last active invocation.</param>
    /// <returns>The initialized handler slot.</returns>
    public static IHandlerSlot CreateUnary<TResponse, TRequest>(
        IEventContext context,
        InvokeEventDefinition<TResponse, TRequest> definition,
        Func<TRequest, CancellationToken, Task<TResponse>> handler,
        Action<IHandlerSlot> onIdle
    )
    {
        return new UnaryHandlerSlot<TResponse, TRequest>(
            context,
            definition,
            async (session, request, cancellationToken) =>
            {
                var response = await handler(request, cancellationToken).ConfigureAwait(false);
                await session.EmitReceiveIfActiveAsync(response, cancellationToken).ConfigureAwait(false);
            },
            onIdle
        );
    }

    /// <summary>
    /// Creates a handler slot for a unary-request, streamed-response Invoke handler.
    /// </summary>
    /// <typeparam name="TResponse">The response item type yielded by the handler stream.</typeparam>
    /// <typeparam name="TRequest">The request payload type accepted by the handler.</typeparam>
    /// <param name="context">The context receiving Invoke protocol deliveries.</param>
    /// <param name="definition">The invoke contract supplying protocol event identifiers.</param>
    /// <param name="handler">The server-streaming handler delegate.</param>
    /// <param name="onIdle">Callback invoked when a retired slot finishes its last active invocation.</param>
    /// <returns>The initialized handler slot.</returns>
    public static IHandlerSlot CreateUnary<TResponse, TRequest>(
        IEventContext context,
        InvokeEventDefinition<TResponse, TRequest> definition,
        Func<TRequest, CancellationToken, IAsyncEnumerable<TResponse>> handler,
        Action<IHandlerSlot> onIdle
    )
    {
        return new UnaryHandlerSlot<TResponse, TRequest>(
            context,
            definition,
            (session, request, cancellationToken) =>
                session.ForwardStreamResponsesAsync(handler(request, cancellationToken), cancellationToken),
            onIdle
        );
    }

    /// <summary>
    /// Creates a handler slot for a request-stream, unary-response Invoke handler.
    /// </summary>
    /// <typeparam name="TResponse">The response payload type returned by the handler.</typeparam>
    /// <typeparam name="TRequest">The request chunk type consumed by the handler stream.</typeparam>
    /// <param name="context">The context receiving Invoke protocol deliveries.</param>
    /// <param name="definition">The invoke contract supplying protocol event identifiers.</param>
    /// <param name="handler">The request-stream handler delegate.</param>
    /// <param name="onIdle">Callback invoked when a retired slot finishes its last active invocation.</param>
    /// <returns>The initialized handler slot.</returns>
    public static IHandlerSlot CreateRequestStream<TResponse, TRequest>(
        IEventContext context,
        InvokeEventDefinition<TResponse, TRequest> definition,
        Func<IAsyncEnumerable<TRequest>, CancellationToken, Task<TResponse>> handler,
        Action<IHandlerSlot> onIdle
    )
    {
        return new RequestStreamHandlerSlot<TResponse, TRequest>(
            context,
            definition,
            async (session, request, cancellationToken) =>
            {
                var response = await handler(request, cancellationToken).ConfigureAwait(false);
                await session.EmitReceiveIfActiveAsync(response, cancellationToken).ConfigureAwait(false);
            },
            onIdle
        );
    }

    /// <summary>
    /// Creates a handler slot for a bidirectional request-stream, response-stream Invoke handler.
    /// </summary>
    /// <typeparam name="TResponse">The response item type yielded by the handler stream.</typeparam>
    /// <typeparam name="TRequest">The request chunk type consumed by the handler stream.</typeparam>
    /// <param name="context">The context receiving Invoke protocol deliveries.</param>
    /// <param name="definition">The invoke contract supplying protocol event identifiers.</param>
    /// <param name="handler">The bidirectional streaming handler delegate.</param>
    /// <param name="onIdle">Callback invoked when a retired slot finishes its last active invocation.</param>
    /// <returns>The initialized handler slot.</returns>
    public static IHandlerSlot CreateRequestStream<TResponse, TRequest>(
        IEventContext context,
        InvokeEventDefinition<TResponse, TRequest> definition,
        Func<IAsyncEnumerable<TRequest>, CancellationToken, IAsyncEnumerable<TResponse>> handler,
        Action<IHandlerSlot> onIdle
    )
    {
        return new RequestStreamHandlerSlot<TResponse, TRequest>(
            context,
            definition,
            (session, request, cancellationToken) =>
                session.ForwardStreamResponsesAsync(handler(request, cancellationToken), cancellationToken),
            onIdle
        );
    }
}
