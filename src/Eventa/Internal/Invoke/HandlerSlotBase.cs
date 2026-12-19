namespace Eventa.Internal.Invoke;

/// <summary>
/// Tracks cancellation and context-death linkage for one materialized handler invocation with
/// race-free <see cref="CancellationTokenSource"/> lifetime management.
/// </summary>
internal abstract class HandlerInvocationState(string invokeId) : IDisposable
{
    private readonly CancellationTokenSource _cancellationSource = new();
    private CancellationTokenRegistration _contextRegistration;
    private int _ctsUsers = 1;
    private int _aborted;
    private int _disposed;

    /// <summary>
    /// Gets the invocation identifier owned by this state.
    /// </summary>
    public string InvokeId { get; } = invokeId;

    /// <summary>
    /// Gets the cancellation token observed by the running handler.
    /// </summary>
    public CancellationToken CancellationToken => _cancellationSource.Token;

    /// <summary>
    /// Gets a value indicating whether cancellation has been requested for this invocation.
    /// </summary>
    public bool IsCancellationRequested => _cancellationSource.IsCancellationRequested;

    /// <summary>
    /// Links this invocation state to the owning context's lifetime token so Context death
    /// aborts the invocation even after its registration has been retired.
    /// </summary>
    /// <param name="contextCancellationToken">The context lifetime cancellation token.</param>
    public void ArmContextCancellation(CancellationToken contextCancellationToken)
    {
        if (!contextCancellationToken.CanBeCanceled) return;

        _contextRegistration = contextCancellationToken.Register(
            static state => ((HandlerInvocationState)state!).Abort(),
            this
        );
    }

    /// <summary>
    /// Cooperatively cancels this invocation at most once, safely coordinating with completion
    /// cleanup so the underlying <see cref="CancellationTokenSource"/> is never accessed after disposal.
    /// </summary>
    public void Abort()
    {
        if (Interlocked.Exchange(ref _aborted, 1) != 0) return;
        if (!TryAcquireCts()) return;

        try
        {
            _cancellationSource.Cancel();
            OnAborted();
        }
        finally
        {
            ReleaseCts();
        }
    }

    /// <summary>
    /// Detaches the context-lifetime registration and releases the handler's reference to the
    /// underlying <see cref="CancellationTokenSource"/>.
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

        _contextRegistration.Unregister();
        ReleaseCts();
    }

    /// <summary>
    /// Runs derived abort actions immediately after <see cref="CancellationToken"/> transitions
    /// to canceled while the cancellation source is still held alive.
    /// </summary>
    protected virtual void OnAborted() { }

    /// <summary>
    /// Attempts to increment the reference count guarding <see cref="_cancellationSource"/>.
    /// </summary>
    /// <returns><see langword="true"/> if acquired before disposal; otherwise <see langword="false"/>.</returns>
    private bool TryAcquireCts()
    {
        while (true)
        {
            var current = Volatile.Read(ref _ctsUsers);
            if (current == 0) return false;
            if (Interlocked.CompareExchange(ref _ctsUsers, current + 1, current) == current) return true;
        }
    }

    /// <summary>
    /// Decrements the reference count guarding <see cref="_cancellationSource"/> and disposes
    /// it when the final holder exits.
    /// </summary>
    private void ReleaseCts()
    {
        if (Interlocked.Decrement(ref _ctsUsers) == 0)
        {
            _cancellationSource.Dispose();
        }
    }
}

/// <summary>
/// Shared generation-aware slot state for one <c>(EventContext, SendId, Delegate)</c>
/// registration identity.
/// </summary>
internal abstract class HandlerSlotBase<TState, TResponse, TRequest> : IHandlerSlot
    where TState : HandlerInvocationState
{
    private readonly Lock _sync = new();
    private readonly Dictionary<string, TState> _activeInvocations = new(StringComparer.Ordinal);
    private readonly AbortTracker _abortTracker = new();
    private readonly BoundedIdSet _settledIds = new();
    private readonly Action<IHandlerSlot> _onIdle;
    private HandlerGeneration? _activeGeneration = new();
    private IDisposable[]? _subscriptions;
    private bool _tornDown;

    /// <summary>
    /// Initializes shared slot state for an invoke handler registration identity.
    /// </summary>
    /// <param name="context">The owning event context.</param>
    /// <param name="definition">The invoke contract definition.</param>
    /// <param name="onIdle">Callback invoked when a retired slot becomes idle.</param>
    protected HandlerSlotBase(
        IEventContext context,
        InvokeEventDefinition<TResponse, TRequest> definition,
        Action<IHandlerSlot> onIdle
    )
    {
        Context = context;
        Definition = definition;
        _onIdle = onIdle;
    }

    protected IEventContext Context { get; }

    protected InvokeEventDefinition<TResponse, TRequest> Definition { get; }

    protected Lock Sync => _sync;

    /// <inheritdoc />
    public HandlerGeneration? ActiveGeneration
    {
        get
        {
            lock (_sync)
            {
                return _activeGeneration;
            }
        }
    }

    /// <summary>
    /// Stores the protocol delivery subscriptions owned by this slot.
    /// </summary>
    /// <param name="subscriptions">The protocol subscriptions created during slot initialization.</param>
    protected void InitializeSubscriptions(IDisposable[] subscriptions)
    {
        _subscriptions = subscriptions;
    }

    /// <inheritdoc />
    public HandlerGeneration ActivateOrJoinGeneration()
    {
        lock (_sync)
        {
            _activeGeneration ??= new HandlerGeneration();
            return _activeGeneration;
        }
    }

    /// <inheritdoc />
    public bool TryRetireGeneration(
        HandlerGeneration generation,
        out IDisposable[]? subscriptionsToDispose
    )
    {
        lock (_sync)
        {
            if (!ReferenceEquals(_activeGeneration, generation))
            {
                subscriptionsToDispose = null;
                return false;
            }

            _activeGeneration = null;
            if (_activeInvocations.Count != 0 || _tornDown)
            {
                subscriptionsToDispose = null;
                return false;
            }

            _tornDown = true;
            subscriptionsToDispose = _subscriptions;
            _subscriptions = null;
            return true;
        }
    }

    /// <inheritdoc />
    public bool TryTeardownIfRetiredAndIdle(out IDisposable[]? subscriptionsToDispose)
    {
        lock (_sync)
        {
            if (_activeGeneration is not null || _activeInvocations.Count != 0 || _tornDown)
            {
                subscriptionsToDispose = null;
                return false;
            }

            _tornDown = true;
            subscriptionsToDispose = _subscriptions;
            _subscriptions = null;
            return true;
        }
    }

    /// <summary>
    /// Looks up an active invocation state for <paramref name="invokeId"/>. Must be called under <see cref="Sync"/>.
    /// </summary>
    /// <param name="invokeId">The invocation identifier to look up.</param>
    /// <param name="state">When this method returns <see langword="true"/>, the active invocation state.</param>
    /// <returns><see langword="true"/> if an active invocation exists; otherwise <see langword="false"/>.</returns>
    protected bool TryGetActiveLocked(string invokeId, out TState? state)
    {
        return _activeInvocations.TryGetValue(invokeId, out state);
    }

    /// <summary>
    /// Determines whether this slot may materialize a new invocation for <paramref name="invokeId"/>.
    /// Must be called under <see cref="Sync"/>.
    /// </summary>
    /// <param name="invokeId">The candidate invocation identifier.</param>
    /// <returns>
    /// <see langword="true"/> when an active generation is open, the context is alive, and the id
    /// has neither an abort tombstone nor a settled record; otherwise <see langword="false"/>.
    /// </returns>
    protected bool CanMaterializeNewLocked(string invokeId)
    {
        return _activeGeneration is not null
            && !Context.CancellationToken.IsCancellationRequested
            && !_abortTracker.Contains(invokeId)
            && !_settledIds.Contains(invokeId);
    }

    /// <summary>
    /// Publishes a newly created active invocation state. Must be called under <see cref="Sync"/>.
    /// </summary>
    /// <param name="state">The invocation state to track.</param>
    protected void TrackActiveLocked(TState state)
    {
        _activeInvocations[state.InvokeId] = state;
    }

    /// <summary>
    /// Records an abort tombstone for the incoming <c>send-abort</c> delivery and aborts any
    /// matching active invocation outside the slot lock.
    /// </summary>
    /// <param name="delivery">The incoming delivery on <c>{tag}-send-abort</c>.</param>
    protected void HandleSendAbort(Delivery delivery)
    {
        if (!InvokeProtocol.TryParseSendAbort(delivery, out var body)) return;

        TState? activeState;
        lock (Sync)
        {
            _abortTracker.Record(body.InvokeId);
            _activeInvocations.TryGetValue(body.InvokeId, out activeState);
        }

        activeState?.Abort();
    }

    /// <summary>
    /// Removes a settled invocation state, records its id for late-frame suppression, releases
    /// its cancellation resources, and notifies the registry if the retired slot is now idle.
    /// </summary>
    /// <param name="state">The invocation state that finished executing.</param>
    protected void CompleteInvocation(TState state)
    {
        bool maybeIdle;
        lock (Sync)
        {
            if (
                _activeInvocations.TryGetValue(state.InvokeId, out var current)
                && ReferenceEquals(current, state)
            )
            {
                _activeInvocations.Remove(state.InvokeId);
            }

            _settledIds.Record(state.InvokeId);
            maybeIdle = _activeGeneration is null && _activeInvocations.Count == 0 && !_tornDown;
        }

        state.Dispose();

        if (maybeIdle)
        {
            _onIdle(this);
        }
    }
}
