namespace Eventa;

/// <summary>
/// Provides application-facing event emission, subscription, and context lifetime capabilities.
/// </summary>
/// <remarks>
/// <see cref="IEventContext"/> is intentionally separate from <see cref="IDeliveryTarget"/> so
/// ordinary event consumers do not automatically receive raw delivery ingress capability.
/// </remarks>
public interface IEventContext : IDisposable
{
    /// <summary>
    /// Gets a token that is canceled when this context ends or is disposed.
    /// </summary>
    CancellationToken CancellationToken { get; }

    /// <summary>
    /// Creates a new opaque delivery and dispatches it locally without consuming forwarding hops.
    /// </summary>
    /// <param name="contentType">A valid media type that describes the body representation.</param>
    /// <param name="eventa">The event and stable body to deliver to local listeners.</param>
    /// <returns>
    /// A task that completes according to the local listener completion semantics of
    /// <see cref="IDeliveryTarget.AcceptAsync"/>.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="contentType"/> or <paramref name="eventa"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="contentType"/> is not a valid media type.
    /// </exception>
    Task EmitAsync(string contentType, EventMessage eventa);

    /// <summary>
    /// Registers a listener for deliveries matching the specified event identifier.
    /// </summary>
    /// <param name="eventId">
    /// The identifier to match using ordinal, case-sensitive comparison. Empty and whitespace
    /// identifiers are valid.
    /// </param>
    /// <param name="handler">The callback that receives matching deliveries and returns a non-null task.</param>
    /// <returns>An <see cref="IDisposable"/> that removes this listener when disposed.</returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="eventId"/> or <paramref name="handler"/> is <see langword="null"/>.
    /// </exception>
    IDisposable Subscribe(string eventId, Func<Delivery, Task> handler);
}
