namespace Eventa;

/// <summary>
/// Describes an invoke contract and the stable base tag used to derive its protocol event identifiers.
/// </summary>
/// <param name="Tag">The stable base identifier used to derive all protocol event ids.</param>
/// <typeparam name="TResponse">The response payload type emitted by the receiver.</typeparam>
/// <typeparam name="TRequest">The request payload type sent by the caller.</typeparam>
public sealed record InvokeEventDefinition<TResponse, TRequest>(string Tag)
{
    /// <summary>
    /// Creates an invoke definition with a generated base tag.
    /// </summary>
    public InvokeEventDefinition() : this(IdGenerator.New()) { }
}
