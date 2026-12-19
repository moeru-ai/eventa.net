using Eventa.Internal;

namespace Eventa;

/// <summary>
/// Provides Eventa's default in-memory implementation of <see cref="IEventContext"/> and
/// <see cref="IDeliveryTarget"/>.
/// </summary>
/// <remarks>
/// <para>
/// <see cref="EventContext"/> routes opaque <see cref="Delivery"/> envelopes by exact ordinal event
/// identifier after atomic recent-delivery duplicate suppression.
/// </para>
/// <para>
/// Disposing the context removes registered listeners and cancels <see cref="CancellationToken"/>
/// without rolling back recent-delivery history.
/// </para>
/// </remarks>
public sealed class EventContext : IEventContext, IDeliveryTarget
{
    private readonly EventListenerStore _listeners = new();
    private readonly RecentDeliveryHistory _recentDeliveries;
    private readonly CancellationTokenSource _lifetime = new();
    private int _disposed;

    /// <summary>
    /// Initializes a new in-memory event context.
    /// </summary>
    public EventContext()
    {
        _recentDeliveries = new RecentDeliveryHistory();
    }

    /// <summary>
    /// Initializes an event context with explicit clock and recent-delivery history limits for
    /// deterministic testing.
    /// </summary>
    /// <param name="timeProvider">The clock used to evaluate recent-delivery expiration.</param>
    /// <param name="recentDeliveryTtl">The duration a delivery identifier remains suppressed.</param>
    /// <param name="recentDeliveryLimit">The maximum number of delivery identifiers retained.</param>
    internal EventContext(TimeProvider timeProvider, TimeSpan recentDeliveryTtl, int recentDeliveryLimit)
    {
        _recentDeliveries = new RecentDeliveryHistory(timeProvider, recentDeliveryTtl, recentDeliveryLimit);
    }

    /// <inheritdoc />
    public CancellationToken CancellationToken => _lifetime.Token;

    /// <summary>
    /// Creates a new in-memory event context.
    /// </summary>
    /// <returns>A new <see cref="EventContext"/> instance.</returns>
    public static EventContext Create()
    {
        return new EventContext();
    }

    /// <inheritdoc />
    public Task EmitAsync(string contentType, EventMessage eventa)
    {
        return AcceptAsync(Delivery.Create(contentType, eventa));
    }

    /// <inheritdoc />
    /// <remarks>
    /// The callback receives the original delivery, event, and body references. Optional business
    /// decoding belongs here, after deduplication and routing. Disposing the subscription only affects
    /// future listener selection. Callbacks already selected for dispatch can still run.
    /// </remarks>
    public IDisposable Subscribe(string eventId, Func<Delivery, Task> handler)
    {
        ArgumentNullException.ThrowIfNull(eventId);
        ArgumentNullException.ThrowIfNull(handler);

        if (Volatile.Read(ref _disposed) != 0) return EmptyDisposable.Instance;

        var subscription = _listeners.SubscribeDelivery(eventId, handler);

        // Dispose raced with Subscribe: remove the listener so a dead context retains no subscriptions.
        if (Volatile.Read(ref _disposed) != 0)
        {
            subscription.Dispose();
            return EmptyDisposable.Instance;
        }

        return subscription;
    }

    /// <inheritdoc />
    public Task AcceptAsync(Delivery delivery)
    {
        ArgumentNullException.ThrowIfNull(delivery);
        // Record admission before listener selection so even unhandled or failed deliveries stay seen.
        // An already-seen ID has no dependency on the first submission's listener tasks.
        if (!_recentDeliveries.TryRegister(delivery.deliveryId)) return Task.CompletedTask;

        var listeners = _listeners.SnapshotDeliveryListeners(delivery.eventa.id);
        if (listeners.Length == 0) return Task.CompletedTask;

        // Give every selected listener an invocation opportunity before publishing any failure.
        var pending = new Task[listeners.Length];
        for (var index = 0; index < listeners.Length; index++)
        {
            try
            {
                pending[index] = listeners[index](delivery)
                    ?? Task.FromException(new InvalidOperationException("A listener returned a null Task."));
            }
            catch (Exception error)
            {
                pending[index] = Task.FromException(error);
            }
        }

        return DeliveryDispatch.CompleteAsync(pending);
    }

    /// <summary>
    /// Removes every listener owned by this context and cancels <see cref="CancellationToken"/>.
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

        _listeners.Clear();
        _lifetime.Cancel();
    }
}
