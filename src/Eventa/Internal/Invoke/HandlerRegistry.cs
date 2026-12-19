using System.Runtime.CompilerServices;

namespace Eventa.Internal.Invoke;

/// <summary>
/// Represents one active registration generation for a handler identity. Reference identity
/// distinguishes successive re-registrations of an equal delegate.
/// </summary>
internal sealed class HandlerGeneration;

/// <summary>
/// Coordinates generation admission, retirement, and idle teardown for one
/// <c>(EventContext, SendId, HandlerDelegate)</c> registration identity.
/// </summary>
internal interface IHandlerSlot
{
    /// <summary>
    /// Gets the currently active generation, or <see langword="null"/> if the slot is retired.
    /// </summary>
    HandlerGeneration? ActiveGeneration { get; }

    /// <summary>
    /// Returns the existing active generation when present, or starts a new active generation on
    /// this slot when the previous generation is retired while older invocations are still running.
    /// </summary>
    /// <returns>The active generation for this registration identity.</returns>
    HandlerGeneration ActivateOrJoinGeneration();

    /// <summary>
    /// Retires <paramref name="generation"/> if it is the slot's current active generation.
    /// </summary>
    /// <param name="generation">The generation owned by the disposer being invoked.</param>
    /// <param name="subscriptionsToDispose">
    /// Subscriptions to dispose outside the registry lock when the slot is retired and has no
    /// remaining active invocations.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the slot should be removed from the registry and torn down;
    /// otherwise <see langword="false"/>.
    /// </returns>
    bool TryRetireGeneration(HandlerGeneration generation, out IDisposable[]? subscriptionsToDispose);

    /// <summary>
    /// Tears down the slot if it is retired and no active invocations remain.
    /// </summary>
    /// <param name="subscriptionsToDispose">
    /// Subscriptions to dispose outside the registry lock when teardown occurs.
    /// </param>
    /// <returns><see langword="true"/> when the slot transitioned to torn down; otherwise <see langword="false"/>.</returns>
    bool TryTeardownIfRetiredAndIdle(out IDisposable[]? subscriptionsToDispose);
}

/// <summary>
/// Stores per-context <see cref="HandlerRegistry"/> instances keyed by context identity.
/// </summary>
internal static class ContextRegistries
{
    private static readonly ConditionalWeakTable<IEventContext, HandlerRegistry> Registries = [];

    /// <summary>
    /// Gets or creates the <see cref="HandlerRegistry"/> associated with <paramref name="context"/>.
    /// </summary>
    /// <param name="context">The context whose handler registry should be resolved.</param>
    /// <returns>The per-context handler registry.</returns>
    public static HandlerRegistry GetFor(IEventContext context)
    {
        return Registries.GetValue(context, static _ => new HandlerRegistry());
    }
}

/// <summary>
/// Manages handler registration identity (<c>EventContext + SendId + Delegate equality</c>),
/// duplicate-registration generations, stale-disposer safety, and retired-registration teardown.
/// </summary>
internal sealed class HandlerRegistry
{
    private readonly Lock _sync = new();
    private readonly Dictionary<string, Dictionary<Delegate, IHandlerSlot>> _slots = new(StringComparer.Ordinal);

    /// <summary>
    /// Registers <paramref name="handler"/> for <paramref name="sendEventId"/> using normal .NET
    /// delegate equality, returning a disposer scoped strictly to the resulting generation.
    /// </summary>
    /// <param name="sendEventId">The invoke request/send event identifier scoping the registration.</param>
    /// <param name="handler">The handler delegate compared by normal .NET delegate equality.</param>
    /// <param name="createSlot">Factory invoked when no active or draining slot exists for the identity.</param>
    /// <returns>A disposer that retires only the generation associated with this registration.</returns>
    public IDisposable Register(
        string sendEventId,
        Delegate handler,
        Func<Action<IHandlerSlot>, IHandlerSlot> createSlot
    )
    {
        ArgumentNullException.ThrowIfNull(sendEventId);
        ArgumentNullException.ThrowIfNull(handler);
        ArgumentNullException.ThrowIfNull(createSlot);

        IHandlerSlot slot;
        HandlerGeneration generation;

        lock (_sync)
        {
            if (!_slots.TryGetValue(sendEventId, out var handlers))
            {
                handlers = [];
                _slots[sendEventId] = handlers;
            }

            if (handlers.TryGetValue(handler, out var existing))
            {
                slot = existing;
                generation = existing.ActivateOrJoinGeneration();
            }
            else
            {
                slot = createSlot(idleSlot => OnSlotBecameIdle(sendEventId, handler, idleSlot));
                handlers[handler] = slot;
                generation = slot.ActiveGeneration!;
            }
        }

        return new ActionDisposable(() => Retire(sendEventId, handler, slot, generation));
    }

    /// <summary>
    /// Retires <paramref name="generation"/> on <paramref name="slot"/> and tears down subscriptions
    /// outside the registry lock when no active invocations remain.
    /// </summary>
    /// <param name="sendEventId">The send event identifier owning the slot.</param>
    /// <param name="handler">The handler delegate key owning the slot.</param>
    /// <param name="slot">The slot instance captured at registration time.</param>
    /// <param name="generation">The generation token captured at registration time.</param>
    private void Retire(
        string sendEventId,
        Delegate handler,
        IHandlerSlot slot,
        HandlerGeneration generation
    )
    {
        IDisposable[]? subscriptionsToDispose;

        lock (_sync)
        {
            if (!slot.TryRetireGeneration(generation, out subscriptionsToDispose)) return;

            RemoveSlotIfCurrentLocked(sendEventId, handler, slot);
        }

        DisposeSubscriptions(subscriptionsToDispose);
    }

    /// <summary>
    /// Handles idle notification from a retired slot whose final active invocation has settled,
    /// removing the slot and disposing its subscriptions outside the registry lock.
    /// </summary>
    /// <param name="sendEventId">The send event identifier owning the slot.</param>
    /// <param name="handler">The handler delegate key owning the slot.</param>
    /// <param name="slot">The slot that reported becoming idle.</param>
    private void OnSlotBecameIdle(string sendEventId, Delegate handler, IHandlerSlot slot)
    {
        IDisposable[]? subscriptionsToDispose;

        lock (_sync)
        {
            if (!slot.TryTeardownIfRetiredAndIdle(out subscriptionsToDispose)) return;

            RemoveSlotIfCurrentLocked(sendEventId, handler, slot);
        }

        DisposeSubscriptions(subscriptionsToDispose);
    }

    /// <summary>
    /// Removes <paramref name="slot"/> from the registry map only if it is still the current entry
    /// for <paramref name="sendEventId"/> and <paramref name="handler"/>. Must be called under <see cref="_sync"/>.
    /// </summary>
    /// <param name="sendEventId">The send event identifier bucket.</param>
    /// <param name="handler">The handler delegate key.</param>
    /// <param name="slot">The slot instance expected to own the map entry.</param>
    private void RemoveSlotIfCurrentLocked(string sendEventId, Delegate handler, IHandlerSlot slot)
    {
        if (!_slots.TryGetValue(sendEventId, out var handlers)) return;
        if (!handlers.TryGetValue(handler, out var current)) return;
        if (!ReferenceEquals(current, slot)) return;

        handlers.Remove(handler);
        if (handlers.Count == 0)
        {
            _slots.Remove(sendEventId);
        }
    }

    /// <summary>
    /// Disposes each protocol subscription in <paramref name="subscriptions"/> when non-null.
    /// </summary>
    /// <param name="subscriptions">The subscriptions collected during slot teardown, if any.</param>
    private static void DisposeSubscriptions(IDisposable[]? subscriptions)
    {
        if (subscriptions is null) return;

        foreach (var subscription in subscriptions)
        {
            subscription.Dispose();
        }
    }
}
