using Eventa.Internal.Invoke;
using Eventa.Protocol.Invoke;

namespace Eventa;

/// <summary>
/// Represents a reusable client for invoke contracts that complete with a single response.
/// </summary>
/// <typeparam name="TResponse">The response payload type returned by each invoke.</typeparam>
/// <typeparam name="TRequest">The request payload type sent by each invoke.</typeparam>
/// <remarks>
/// Each call allocates a fresh invoke id, subscribes to dynamic response channels for that id,
/// and settles on the first valid correlated response or error, explicit cancellation, or context
/// termination.
/// </remarks>
public sealed class InvokeClient<TResponse, TRequest>
{
    private readonly Func<IEventContext> _contextFactory;
    private readonly InvokeEventDefinition<TResponse, TRequest> _definition;

    /// <summary>
    /// Initializes a unary invoke client with a context factory and invoke contract definition.
    /// </summary>
    /// <param name="contextFactory">A factory that resolves the context used for each invoke.</param>
    /// <param name="eventDefinition">The invoke definition that supplies protocol event identifiers.</param>
    internal InvokeClient(
        Func<IEventContext> contextFactory,
        InvokeEventDefinition<TResponse, TRequest> eventDefinition
    )
    {
        _contextFactory = contextFactory;
        _definition = eventDefinition;
    }

    /// <summary>
    /// Sends one request and awaits one terminal response for the bound invoke contract.
    /// </summary>
    /// <param name="request">The request payload to send to the handler.</param>
    /// <returns>A task that resolves to the handler response payload.</returns>
    /// <exception cref="OperationCanceledException">The returned task is canceled.</exception>
    public Task<TResponse> InvokeAsync(TRequest request)
    {
        return InvokeAsync(request, CancellationToken.None);
    }

    /// <summary>
    /// Sends one request and awaits one terminal response for the bound invoke contract.
    /// </summary>
    /// <param name="request">The request payload to send to the handler.</param>
    /// <param name="cancellationToken">
    /// A token that aborts the invoke locally and emits the protocol abort event when canceled.
    /// </param>
    /// <returns>A task that resolves to the handler response payload.</returns>
    /// <exception cref="OperationCanceledException">The returned task is canceled.</exception>
    public Task<TResponse> InvokeAsync(TRequest request, CancellationToken cancellationToken)
    {
        var context = _contextFactory();

        return new UnarySessionEngine<TResponse, TRequest>(
            context,
            _definition,
            sendDispatchMode: SendDispatchMode.InlineAfterCancellationArmed,
            (invokeId, requestCancellationToken) =>
                requestCancellationToken.IsCancellationRequested
                    ? Task.CompletedTask
                    : InvokeProtocol.EmitAsync(context, _definition.SendId, new SendBody(invokeId, request)),
            cancellationToken
        ).Run();
    }

    /// <summary>
    /// Sends a request stream and awaits one terminal response for the bound invoke contract.
    /// </summary>
    /// <param name="request">The async sequence whose items should be forwarded as request chunks.</param>
    /// <returns>A task that resolves to the handler response payload.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="request"/> is <see langword="null"/>.</exception>
    /// <exception cref="OperationCanceledException">The returned task is canceled.</exception>
    public Task<TResponse> InvokeAsync(IAsyncEnumerable<TRequest> request)
    {
        return InvokeAsync(request, CancellationToken.None);
    }

    /// <summary>
    /// Sends a request stream and awaits one terminal response for the bound invoke contract.
    /// </summary>
    /// <param name="request">The async sequence whose items should be forwarded as request chunks.</param>
    /// <param name="cancellationToken">
    /// A token that aborts the invoke locally and emits the protocol abort event when canceled.
    /// </param>
    /// <returns>A task that resolves to the handler response payload.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="request"/> is <see langword="null"/>.</exception>
    /// <exception cref="OperationCanceledException">The returned task is canceled.</exception>
    public Task<TResponse> InvokeAsync(IAsyncEnumerable<TRequest> request, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);

        var context = _contextFactory();

        return new UnarySessionEngine<TResponse, TRequest>(
            context,
            _definition,
            sendDispatchMode: SendDispatchMode.QueueOnThreadPool,
            (invokeId, requestCancellationToken) =>
                RequestStreamPump.PumpAsync(context, _definition, invokeId, request, requestCancellationToken),
            cancellationToken
        ).Run();
    }
}
