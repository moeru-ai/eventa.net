using Eventa.Internal.Invoke;
using Eventa.Protocol.Invoke;

namespace Eventa;

/// <summary>
/// Represents a reusable client for invoke contracts that return streamed responses.
/// </summary>
/// <typeparam name="TResponse">The response payload type yielded by each invoke stream.</typeparam>
/// <typeparam name="TRequest">The request payload type sent by each invoke.</typeparam>
/// <remarks>
/// Each invocation allocates a fresh invoke id, subscribes to dynamic response channels for that
/// id, and exposes correlated response items in arrival order until the first valid terminal,
/// explicit cancellation, or context termination.
/// </remarks>
public sealed class InvokeStreamClient<TResponse, TRequest>
{
    private readonly Func<IEventContext> _contextFactory;
    private readonly InvokeEventDefinition<TResponse, TRequest> _definition;

    /// <summary>
    /// Initializes a streaming invoke client with a context factory and invoke contract definition.
    /// </summary>
    /// <param name="contextFactory">A factory that resolves the context used for each invoke.</param>
    /// <param name="eventDefinition">The invoke definition that supplies protocol event identifiers.</param>
    internal InvokeStreamClient(
        Func<IEventContext> contextFactory,
        InvokeEventDefinition<TResponse, TRequest> eventDefinition
    )
    {
        _contextFactory = contextFactory;
        _definition = eventDefinition;
    }

    /// <summary>
    /// Sends one request payload and returns the streamed responses for the invoke.
    /// </summary>
    /// <param name="request">The unary request payload to send to the handler.</param>
    /// <returns>An async sequence that yields response items for this invoke.</returns>
    /// <exception cref="OperationCanceledException">Enumeration observes cancellation of the invoke.</exception>
    public IAsyncEnumerable<TResponse> InvokeAsync(TRequest request)
    {
        return InvokeAsync(request, CancellationToken.None);
    }

    /// <summary>
    /// Sends one request payload and returns the streamed responses for the invoke.
    /// </summary>
    /// <param name="request">The unary request payload to send to the handler.</param>
    /// <param name="cancellationToken">
    /// A token that aborts the invoke locally and emits the protocol abort event when canceled.
    /// </param>
    /// <returns>An async sequence that yields response items for this invoke.</returns>
    /// <exception cref="OperationCanceledException">Enumeration observes cancellation of the invoke.</exception>
    public IAsyncEnumerable<TResponse> InvokeAsync(TRequest request, CancellationToken cancellationToken)
    {
        var context = _contextFactory();

        return new StreamSessionEngine<TResponse, TRequest>(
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
    /// Sends a request stream and returns the streamed responses for the invoke.
    /// </summary>
    /// <param name="request">The async sequence whose items should be forwarded as request chunks.</param>
    /// <returns>An async sequence that yields response items for this invoke.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="request"/> is <see langword="null"/>.</exception>
    /// <exception cref="OperationCanceledException">Enumeration observes cancellation of the invoke.</exception>
    public IAsyncEnumerable<TResponse> InvokeAsync(IAsyncEnumerable<TRequest> request)
    {
        return InvokeAsync(request, CancellationToken.None);
    }

    /// <summary>
    /// Sends a request stream and returns the streamed responses for the invoke.
    /// </summary>
    /// <param name="request">The async sequence whose items should be forwarded as request chunks.</param>
    /// <param name="cancellationToken">
    /// A token that aborts the invoke locally and emits the protocol abort event when canceled.
    /// </param>
    /// <returns>An async sequence that yields response items for this invoke.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="request"/> is <see langword="null"/>.</exception>
    /// <exception cref="OperationCanceledException">Enumeration observes cancellation of the invoke.</exception>
    public IAsyncEnumerable<TResponse> InvokeAsync(IAsyncEnumerable<TRequest> request, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);

        var context = _contextFactory();

        return new StreamSessionEngine<TResponse, TRequest>(
            context,
            _definition,
            sendDispatchMode: SendDispatchMode.QueueOnThreadPool,
            (invokeId, requestCancellationToken) =>
                RequestStreamPump.PumpAsync(context, _definition, invokeId, request, requestCancellationToken),
            cancellationToken
        ).Run();
    }
}
