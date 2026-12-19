namespace Eventa;

/// <summary>
/// Describes a named event and its application payload contract.
/// </summary>
/// <typeparam name="TPayload">The payload type carried by the event.</typeparam>
/// <param name="Id">The stable identifier used to route the event.</param>
public sealed record EventDefinition<TPayload>(string Id)
{
    /// <summary>
    /// Creates an event definition with a generated identifier.
    /// </summary>
    public EventDefinition() : this(IdGenerator.New()) { }
}
