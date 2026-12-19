using Eventa.Protocol.Invoke;

namespace Eventa.Internal.Invoke;

/// <summary>
/// Controls when the client dispatches request traffic after subscriptions and cancellation are armed.
/// </summary>
internal enum SendDispatchMode
{
    /// <summary>
    /// Sends inline once local cancellation is armed so a queued send cannot outrun an early abort.
    /// </summary>
    InlineAfterCancellationArmed,

    /// <summary>
    /// Queues request pumping to the thread pool, which is suitable for async request streams.
    /// </summary>
    QueueOnThreadPool,
}

/// <summary>
/// Owns the shared client-side Invoke lifecycle over <see cref="Delivery"/>: dynamic response
/// event IDs, body <c>invokeId</c> correlation, <c>protocol=invoke</c> gating, explicit abort,
/// context-death cleanup, and multi-responder settlement.
/// </summary>
internal abstract class SessionEngine<TResponse, TRequest>
{
    private readonly Func<string, CancellationToken, Task> _sendRequest;
    private readonly SendDispatchMode _sendDispatchMode;
    private readonly CancellationToken _cancellationToken;
    private readonly CancellationTokenSource _requestCancellationSource;
    private readonly CancellationToken _requestCancellationToken;
    private readonly List<IDisposable> _subscriptions = [];
    private readonly string _invokeId = IdGenerator.New();
    private int _finished;

    /// <summary>
    /// Initializes a client-side Invoke session with linked caller and context cancellation tokens.
    /// </summary>
    /// <param name="context">The context used to subscribe to dynamic response channels and emit requests.</param>
    /// <param name="definition">The invoke contract definition.</param>
    /// <param name="sendDispatchMode">Controls whether request sending starts inline or on the thread pool.</param>
    /// <param name="sendRequest">The delegate that emits request frames for the generated invoke id.</param>
    /// <param name="cancellationToken">The caller-supplied cancellation token.</param>
    protected SessionEngine(
        IEventContext context,
        InvokeEventDefinition<TResponse, TRequest> definition,
        SendDispatchMode sendDispatchMode,
        Func<string, CancellationToken, Task> sendRequest,
        CancellationToken cancellationToken
    )
    {
        Context = context;
        Definition = definition;
        _sendDispatchMode = sendDispatchMode;
        _sendRequest = sendRequest;
        _cancellationToken = cancellationToken;
        _requestCancellationSource = CreateRequestCancellationSource(cancellationToken, context.CancellationToken);
        _requestCancellationToken = _requestCancellationSource.Token;
    }

    protected IEventContext Context { get; }

    protected InvokeEventDefinition<TResponse, TRequest> Definition { get; }

    protected string InvokeId => _invokeId;

    protected CancellationToken CancellationToken => _cancellationToken;

    protected bool IsFinished => Volatile.Read(ref _finished) != 0;

    /// <summary>
    /// Subscribes to the dynamic <c>{tag}-receive-{invokeId}</c> channel and forwards correlated
    /// response payloads to <paramref name="onReceive"/>.
    /// </summary>
    /// <param name="onReceive">Callback invoked for each correlated response value.</param>
    /// <param name="onContentMismatch">Callback invoked when a correlated runtime value cannot be projected to <typeparamref name="TResponse"/>.</param>
    protected void SubscribeToReceive(Action<TResponse> onReceive, Action<Exception> onContentMismatch)
    {
        _subscriptions.Add(
            Context.Subscribe(
                Definition.GetReceiveId(_invokeId),
                delivery =>
                {
                    if (!InvokeProtocol.TryParseReceive(delivery, _invokeId, out var body))
                    {
                        return Task.CompletedTask;
                    }

                    if (!InvokeProtocol.TryExtractTypedContent(body.Content, out TResponse value))
                    {
                        onContentMismatch(
                            new InvalidOperationException(
                                $"Invoke response content could not be projected to '{typeof(TResponse)}' without an application codec."
                            )
                        );
                        return Task.CompletedTask;
                    }

                    onReceive(value);
                    return Task.CompletedTask;
                }
            )
        );
    }

    /// <summary>
    /// Subscribes to the dynamic <c>{tag}-receive-error-{invokeId}</c> channel and forwards
    /// correlated terminal errors to <paramref name="onError"/>.
    /// </summary>
    /// <param name="onError">Callback invoked with the exception projected from the error frame.</param>
    protected void SubscribeToReceiveError(Action<Exception> onError)
    {
        _subscriptions.Add(
            Context.Subscribe(
                Definition.GetReceiveErrorId(_invokeId),
                delivery =>
                {
                    if (!InvokeProtocol.TryParseReceiveError(delivery, _invokeId, out var body))
                    {
                        return Task.CompletedTask;
                    }

                    onError(InvokeProtocol.ToException(body.Content.Error));
                    return Task.CompletedTask;
                }
            )
        );
    }

    /// <summary>
    /// Subscribes to the dynamic <c>{tag}-receive-stream-end-{invokeId}</c> channel and notifies
    /// <paramref name="onStreamEnd"/> when a correlated completion frame arrives.
    /// </summary>
    /// <param name="onStreamEnd">Callback invoked when the response stream terminates normally.</param>
    protected void SubscribeToReceiveStreamEnd(Action onStreamEnd)
    {
        _subscriptions.Add(
            Context.Subscribe(
                Definition.GetReceiveStreamEndId(_invokeId),
                delivery =>
                {
                    if (!InvokeProtocol.TryParseReceiveStreamEnd(delivery, _invokeId, out _))
                    {
                        return Task.CompletedTask;
                    }

                    onStreamEnd();
                    return Task.CompletedTask;
                }
            )
        );
    }

    /// <summary>
    /// Arms context-death and caller cancellation listeners after response subscriptions are active,
    /// then dispatches request sending.
    /// </summary>
    /// <param name="onContextDeath">Callback invoked when the owning context terminates.</param>
    /// <param name="onCancellation">Callback invoked when the caller's cancellation token triggers.</param>
    /// <param name="onSendFault">Callback invoked when local request emission fails.</param>
    /// <returns>
    /// <see langword="true"/> when the session remains active after dispatch begins; otherwise
    /// <see langword="false"/> if a terminal transition already won.
    /// </returns>
    protected bool TryStart(Action onContextDeath, Action onCancellation, Action<Exception> onSendFault)
    {
        if (IsFinished) return false;

        if (!ClientCancellation.TryArm(_subscriptions, onContextDeath, Context.CancellationToken))
        {
            return false;
        }

        if (!ClientCancellation.TryArm(_subscriptions, onCancellation, _cancellationToken))
        {
            return false;
        }

        DispatchSendRequest(onContextDeath, onCancellation, onSendFault);
        return !IsFinished;
    }

    /// <summary>
    /// Transitions the session to its terminal state exactly once, optionally emitting a single
    /// <c>{tag}-send-abort</c> frame when the context is still alive, and releases all subscriptions.
    /// </summary>
    /// <param name="emitAbort">Whether to emit <c>{tag}-send-abort</c> on this transition.</param>
    /// <param name="complete">Callback that settles the caller-facing task or response queue.</param>
    protected void Finish(bool emitAbort, Action complete)
    {
        if (Interlocked.Exchange(ref _finished, 1) != 0) return;

        _requestCancellationSource.Cancel();

        if (emitAbort && !Context.CancellationToken.IsCancellationRequested)
        {
            InvokeProtocol.EmitAndObserve(Context, Definition.SendAbortId, new AbortBody(_invokeId));
        }

        complete();
        Cleanup();
        _requestCancellationSource.Dispose();
    }

    /// <summary>
    /// Dispatches request sending either inline or queued on the thread pool once cancellation is armed.
    /// </summary>
    /// <param name="onContextDeath">Callback invoked if the context died before send dispatch.</param>
    /// <param name="onCancellation">Callback invoked if the caller canceled before send dispatch.</param>
    /// <param name="onSendFault">Callback invoked if local request emission fails.</param>
    private void DispatchSendRequest(Action onContextDeath, Action onCancellation, Action<Exception> onSendFault)
    {
        if (IsFinished) return;

        if (Context.CancellationToken.IsCancellationRequested)
        {
            onContextDeath();
            return;
        }

        if (_cancellationToken.IsCancellationRequested)
        {
            onCancellation();
            return;
        }

        if (_sendDispatchMode is SendDispatchMode.InlineAfterCancellationArmed)
        {
            _ = ExecuteSendRequestAsync(onSendFault);
            return;
        }

        _ = Task.Run(() => ExecuteSendRequestAsync(onSendFault), _requestCancellationToken);
    }

    /// <summary>
    /// Invokes <see cref="_sendRequest"/> and forwards non-canceled local emission failures to
    /// <paramref name="onSendFault"/>.
    /// </summary>
    /// <param name="onSendFault">Callback that faults the session on local send failure.</param>
    /// <returns>A task representing the outbound send operation.</returns>
    private async Task ExecuteSendRequestAsync(Action<Exception> onSendFault)
    {
        try
        {
            await _sendRequest(_invokeId, _requestCancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (_requestCancellationToken.IsCancellationRequested) { return; }
        catch (Exception error)
        {
            onSendFault(error);
        }
    }

    /// <summary>
    /// Disposes all dynamic response subscriptions and cancellation registrations owned by this session.
    /// </summary>
    private void Cleanup()
    {
        foreach (var subscription in _subscriptions)
        {
            subscription.Dispose();
        }
    }

    /// <summary>
    /// Creates a <see cref="CancellationTokenSource"/> linked to whichever of
    /// <paramref name="callerToken"/> and <paramref name="contextToken"/> can be canceled.
    /// </summary>
    /// <param name="callerToken">The caller-supplied cancellation token.</param>
    /// <param name="contextToken">The owning context's lifetime cancellation token.</param>
    /// <returns>A new <see cref="CancellationTokenSource"/> for outbound request pumping.</returns>
    private static CancellationTokenSource CreateRequestCancellationSource(
        CancellationToken callerToken,
        CancellationToken contextToken
    )
    {
        if (callerToken.CanBeCanceled && contextToken.CanBeCanceled)
        {
            return CancellationTokenSource.CreateLinkedTokenSource(callerToken, contextToken);
        }

        if (callerToken.CanBeCanceled)
        {
            return CancellationTokenSource.CreateLinkedTokenSource(callerToken);
        }

        if (contextToken.CanBeCanceled)
        {
            return CancellationTokenSource.CreateLinkedTokenSource(contextToken);
        }

        return new CancellationTokenSource();
    }
}
