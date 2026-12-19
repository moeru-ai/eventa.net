using Eventa.Internal;
using Eventa.Internal.Invoke;
using Eventa.Protocol.Invoke;

namespace Eventa;

/// <summary>
/// Exposes client, handler registration, and adapter helpers for unary and streaming invoke contracts.
/// </summary>
/// <remarks>
/// Use <see cref="CreateInvokeClient{TResponse, TRequest}(IEventContext, InvokeEventDefinition{TResponse, TRequest})"/>
/// and <see cref="RegisterInvokeHandler{TResponse, TRequest}(IEventContext, InvokeEventDefinition{TResponse, TRequest}, Func{TRequest, CancellationToken, Task{TResponse}})"/>
/// for single-response contracts, or <see cref="CreateStreamClient{TResponse, TRequest}(IEventContext, InvokeEventDefinition{TResponse, TRequest})"/>
/// and <see cref="RegisterStreamHandler{TResponse, TRequest}(IEventContext, InvokeEventDefinition{TResponse, TRequest}, Func{TRequest, CancellationToken, IAsyncEnumerable{TResponse}})"/>
/// for streamed responses. Both shapes support unary and <see cref="IAsyncEnumerable{T}"/> requests.
/// </remarks>
public static class EventInvoke
{
    /// <summary>
    /// Provides unary and streaming invoke client and handler extensions for <see cref="IEventContext"/>.
    /// </summary>
    /// <param name="context">The context that sends and receives invoke protocol deliveries.</param>
    extension(IEventContext context)
    {
        /// <summary>
        /// Creates a unary invoke client bound to this context and invoke definition.
        /// </summary>
        /// <typeparam name="TResponse">The response payload type returned by the handler.</typeparam>
        /// <typeparam name="TRequest">The request payload type sent by the caller.</typeparam>
        /// <param name="eventDefinition">The invoke contract that defines the protocol event ids.</param>
        /// <returns>A reusable client that can issue invokes against the contract.</returns>
        /// <exception cref="ArgumentNullException">
        /// <paramref name="context"/> or <paramref name="eventDefinition"/> is <see langword="null"/>.
        /// </exception>
        public InvokeClient<TResponse, TRequest> CreateInvokeClient<TResponse, TRequest>(
            InvokeEventDefinition<TResponse, TRequest> eventDefinition
        )
        {
            ArgumentNullException.ThrowIfNull(context);
            ArgumentNullException.ThrowIfNull(eventDefinition);

            return CreateInvokeClient(() => context, eventDefinition);
        }

        /// <summary>
        /// Creates a streaming invoke client bound to this context and invoke definition.
        /// </summary>
        /// <typeparam name="TResponse">The response payload type yielded by the stream.</typeparam>
        /// <typeparam name="TRequest">The request payload type sent by the caller.</typeparam>
        /// <param name="eventDefinition">The invoke contract that defines the protocol event ids.</param>
        /// <returns>A reusable client that can issue streaming invokes against the contract.</returns>
        /// <exception cref="ArgumentNullException">
        /// <paramref name="context"/> or <paramref name="eventDefinition"/> is <see langword="null"/>.
        /// </exception>
        public InvokeStreamClient<TResponse, TRequest> CreateStreamClient<TResponse, TRequest>(
            InvokeEventDefinition<TResponse, TRequest> eventDefinition
        )
        {
            ArgumentNullException.ThrowIfNull(context);
            ArgumentNullException.ThrowIfNull(eventDefinition);

            return CreateStreamClient(() => context, eventDefinition);
        }

        /// <summary>
        /// Registers a unary-request, unary-response handler for the supplied invoke contract.
        /// </summary>
        /// <typeparam name="TResponse">The response payload type returned by the handler.</typeparam>
        /// <typeparam name="TRequest">The request payload type sent by the caller.</typeparam>
        /// <param name="eventDefinition">The invoke contract that defines the protocol event ids.</param>
        /// <param name="handler">
        /// The asynchronous handler that receives one request payload and returns one response payload.
        /// </param>
        /// <returns>
        /// An <see cref="IDisposable"/> that retires this registration generation without cancelling
        /// already-materialized invocations.
        /// </returns>
        /// <exception cref="ArgumentNullException">
        /// <paramref name="context"/>, <paramref name="eventDefinition"/>, or <paramref name="handler"/>
        /// is <see langword="null"/>.
        /// </exception>
        public IDisposable RegisterInvokeHandler<TResponse, TRequest>(
            InvokeEventDefinition<TResponse, TRequest> eventDefinition,
            Func<TRequest, CancellationToken, Task<TResponse>> handler
        )
        {
            ArgumentNullException.ThrowIfNull(context);
            ArgumentNullException.ThrowIfNull(eventDefinition);
            ArgumentNullException.ThrowIfNull(handler);

            if (context.CancellationToken.IsCancellationRequested) return EmptyDisposable.Instance;

            return ContextRegistries
                .GetFor(context)
                .Register(
                    eventDefinition.SendId,
                    handler,
                    onIdle => HandlerFactory.CreateUnary(context, eventDefinition, handler, onIdle)
                );
        }

        /// <summary>
        /// Registers a request-stream, unary-response handler for the supplied invoke contract.
        /// </summary>
        /// <typeparam name="TResponse">The response payload type returned by the handler.</typeparam>
        /// <typeparam name="TRequest">The request payload type produced by the caller stream.</typeparam>
        /// <param name="eventDefinition">The invoke contract that defines the protocol event ids.</param>
        /// <param name="handler">
        /// The asynchronous handler that consumes the caller's request stream and returns one response.
        /// </param>
        /// <returns>
        /// An <see cref="IDisposable"/> that retires this registration generation without cancelling
        /// already-materialized invocations.
        /// </returns>
        /// <exception cref="ArgumentNullException">
        /// <paramref name="context"/>, <paramref name="eventDefinition"/>, or <paramref name="handler"/>
        /// is <see langword="null"/>.
        /// </exception>
        public IDisposable RegisterInvokeHandler<TResponse, TRequest>(
            InvokeEventDefinition<TResponse, TRequest> eventDefinition,
            Func<IAsyncEnumerable<TRequest>, CancellationToken, Task<TResponse>> handler
        )
        {
            ArgumentNullException.ThrowIfNull(context);
            ArgumentNullException.ThrowIfNull(eventDefinition);
            ArgumentNullException.ThrowIfNull(handler);

            if (context.CancellationToken.IsCancellationRequested) return EmptyDisposable.Instance;

            return ContextRegistries
                .GetFor(context)
                .Register(
                    eventDefinition.SendId,
                    handler,
                    onIdle => HandlerFactory.CreateRequestStream(context, eventDefinition, handler, onIdle)
                );
        }

        /// <summary>
        /// Registers a unary-request, stream-response handler for the supplied invoke contract.
        /// </summary>
        /// <typeparam name="TResponse">The response payload type yielded by the handler.</typeparam>
        /// <typeparam name="TRequest">The unary request payload type sent by the caller.</typeparam>
        /// <param name="eventDefinition">The invoke contract that defines the protocol event ids.</param>
        /// <param name="handler">
        /// The handler that receives one request payload and yields zero or more response items.
        /// </param>
        /// <returns>
        /// An <see cref="IDisposable"/> that retires this registration generation without cancelling
        /// already-materialized invocations.
        /// </returns>
        /// <exception cref="ArgumentNullException">
        /// <paramref name="context"/>, <paramref name="eventDefinition"/>, or <paramref name="handler"/>
        /// is <see langword="null"/>.
        /// </exception>
        public IDisposable RegisterStreamHandler<TResponse, TRequest>(
            InvokeEventDefinition<TResponse, TRequest> eventDefinition,
            Func<TRequest, CancellationToken, IAsyncEnumerable<TResponse>> handler
        )
        {
            ArgumentNullException.ThrowIfNull(context);
            ArgumentNullException.ThrowIfNull(eventDefinition);
            ArgumentNullException.ThrowIfNull(handler);

            if (context.CancellationToken.IsCancellationRequested) return EmptyDisposable.Instance;

            return ContextRegistries
                .GetFor(context)
                .Register(
                    eventDefinition.SendId,
                    handler,
                    onIdle => HandlerFactory.CreateUnary(context, eventDefinition, handler, onIdle)
                );
        }

        /// <summary>
        /// Registers a request-stream, stream-response handler for the supplied invoke contract.
        /// </summary>
        /// <typeparam name="TResponse">The response payload type yielded by the handler.</typeparam>
        /// <typeparam name="TRequest">The request payload type produced by the caller stream.</typeparam>
        /// <param name="eventDefinition">The invoke contract that defines the protocol event ids.</param>
        /// <param name="handler">
        /// The handler that consumes the caller's request stream and yields zero or more response items.
        /// </param>
        /// <returns>
        /// An <see cref="IDisposable"/> that retires this registration generation without cancelling
        /// already-materialized invocations.
        /// </returns>
        /// <exception cref="ArgumentNullException">
        /// <paramref name="context"/>, <paramref name="eventDefinition"/>, or <paramref name="handler"/>
        /// is <see langword="null"/>.
        /// </exception>
        public IDisposable RegisterStreamHandler<TResponse, TRequest>(
            InvokeEventDefinition<TResponse, TRequest> eventDefinition,
            Func<IAsyncEnumerable<TRequest>, CancellationToken, IAsyncEnumerable<TResponse>> handler
        )
        {
            ArgumentNullException.ThrowIfNull(context);
            ArgumentNullException.ThrowIfNull(eventDefinition);
            ArgumentNullException.ThrowIfNull(handler);

            if (context.CancellationToken.IsCancellationRequested) return EmptyDisposable.Instance;

            return ContextRegistries
                .GetFor(context)
                .Register(
                    eventDefinition.SendId,
                    handler,
                    onIdle => HandlerFactory.CreateRequestStream(context, eventDefinition, handler, onIdle)
                );
        }
    }

    /// <summary>
    /// Creates a unary invoke client that resolves its context lazily for each call.
    /// </summary>
    /// <typeparam name="TResponse">The response payload type returned by the handler.</typeparam>
    /// <typeparam name="TRequest">The request payload type sent by the caller.</typeparam>
    /// <param name="contextFactory">A factory that supplies the context used for each invoke.</param>
    /// <param name="eventDefinition">The invoke contract that defines the protocol event ids.</param>
    /// <returns>A reusable client that can issue invokes against the contract.</returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="contextFactory"/> or <paramref name="eventDefinition"/> is <see langword="null"/>.
    /// </exception>
    public static InvokeClient<TResponse, TRequest> CreateInvokeClient<TResponse, TRequest>(
        Func<IEventContext> contextFactory,
        InvokeEventDefinition<TResponse, TRequest> eventDefinition
    )
    {
        ArgumentNullException.ThrowIfNull(contextFactory);
        ArgumentNullException.ThrowIfNull(eventDefinition);

        return new InvokeClient<TResponse, TRequest>(contextFactory, eventDefinition);
    }

    /// <summary>
    /// Creates a streaming invoke client that resolves its context lazily for each call.
    /// </summary>
    /// <typeparam name="TResponse">The response payload type yielded by the stream.</typeparam>
    /// <typeparam name="TRequest">The request payload type sent by the caller.</typeparam>
    /// <param name="contextFactory">A factory that supplies the context used for each invoke.</param>
    /// <param name="eventDefinition">The invoke contract that defines the protocol event ids.</param>
    /// <returns>A reusable client that can issue streaming invokes against the contract.</returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="contextFactory"/> or <paramref name="eventDefinition"/> is <see langword="null"/>.
    /// </exception>
    public static InvokeStreamClient<TResponse, TRequest> CreateStreamClient<TResponse, TRequest>(
        Func<IEventContext> contextFactory,
        InvokeEventDefinition<TResponse, TRequest> eventDefinition
    )
    {
        ArgumentNullException.ThrowIfNull(contextFactory);
        ArgumentNullException.ThrowIfNull(eventDefinition);

        return new InvokeStreamClient<TResponse, TRequest>(contextFactory, eventDefinition);
    }

    /// <summary>
    /// Adapts a callback-driven streaming handler to Eventa's async-sequence handler shape.
    /// </summary>
    /// <typeparam name="TResponse">The response payload type emitted by the handler.</typeparam>
    /// <typeparam name="TRequest">The request payload type accepted by the handler.</typeparam>
    /// <param name="handler">
    /// The callback-based handler that pushes responses through the provided writer callback.
    /// </param>
    /// <returns>
    /// A stream handler compatible with <see cref="RegisterStreamHandler{TResponse, TRequest}(IEventContext, InvokeEventDefinition{TResponse, TRequest}, Func{TRequest, CancellationToken, IAsyncEnumerable{TResponse}})"/>.
    /// </returns>
    /// <remarks>
    /// Response items are buffered in an <see cref="AsyncSignalQueue{T}"/>, so completion and
    /// faults flow to the caller through normal async-enumerator semantics.
    /// </remarks>
    /// <exception cref="ArgumentNullException"><paramref name="handler"/> is <see langword="null"/>.</exception>
    public static Func<TRequest, CancellationToken, IAsyncEnumerable<TResponse>> ToStreamHandler<TResponse, TRequest>(
        Func<TRequest, Func<TResponse, ValueTask>, CancellationToken, Task> handler
    )
    {
        ArgumentNullException.ThrowIfNull(handler);

        return (request, cancellationToken) =>
        {
            AsyncSignalQueue<TResponse> responses = new();

            _ = Task.Run(async () =>
            {
                try
                {
                    await handler(request, response =>
                    {
                        responses.TryWrite(response);
                        return ValueTask.CompletedTask;
                    }, cancellationToken).ConfigureAwait(false);
                    responses.Complete();
                }
                catch (Exception error)
                {
                    responses.Fault(error);
                }
            }, CancellationToken.None);

            return responses.ReadAll();
        };
    }
}
