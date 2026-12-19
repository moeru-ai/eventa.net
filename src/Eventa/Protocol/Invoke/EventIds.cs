namespace Eventa.Protocol.Invoke;

/// <summary>
/// Provides derived Invoke protocol event identifiers for <see cref="InvokeEventDefinition{TResponse, TRequest}"/>.
/// </summary>
public static class EventIds
{
    /// <summary>
    /// Provides derived send and dynamic receive event identifiers for an invoke definition.
    /// </summary>
    /// <typeparam name="TResponse">The response payload type emitted by the receiver.</typeparam>
    /// <typeparam name="TRequest">The request payload type sent by the caller.</typeparam>
    /// <param name="definition">The invoke contract whose base tag is used to derive event ids.</param>
    extension<TResponse, TRequest>(InvokeEventDefinition<TResponse, TRequest> definition)
    {
        /// <summary>
        /// Gets the derived event id used to send request payloads (<c>{tag}-send</c>).
        /// </summary>
        /// <exception cref="ArgumentNullException"><paramref name="definition"/> is <see langword="null"/>.</exception>
        public string SendId
        {
            get
            {
                ArgumentNullException.ThrowIfNull(definition);
                return $"{definition.Tag}-send";
            }
        }

        /// <summary>
        /// Gets the derived event id used to surface request-side send failures (<c>{tag}-send-error</c>).
        /// </summary>
        /// <exception cref="ArgumentNullException"><paramref name="definition"/> is <see langword="null"/>.</exception>
        public string SendErrorId
        {
            get
            {
                ArgumentNullException.ThrowIfNull(definition);
                return $"{definition.Tag}-send-error";
            }
        }

        /// <summary>
        /// Gets the derived event id used to mark the end of a request stream (<c>{tag}-send-stream-end</c>).
        /// </summary>
        /// <exception cref="ArgumentNullException"><paramref name="definition"/> is <see langword="null"/>.</exception>
        public string SendStreamEndId
        {
            get
            {
                ArgumentNullException.ThrowIfNull(definition);
                return $"{definition.Tag}-send-stream-end";
            }
        }

        /// <summary>
        /// Gets the derived event id used to abort an inflight invoke (<c>{tag}-send-abort</c>).
        /// </summary>
        /// <exception cref="ArgumentNullException"><paramref name="definition"/> is <see langword="null"/>.</exception>
        public string SendAbortId
        {
            get
            {
                ArgumentNullException.ThrowIfNull(definition);
                return $"{definition.Tag}-send-abort";
            }
        }

        /// <summary>
        /// Derives the dynamic event id used to deliver response payloads for <paramref name="invokeId"/>
        /// (<c>{tag}-receive-{invokeId}</c>).
        /// </summary>
        /// <param name="invokeId">The non-empty invocation identifier.</param>
        /// <returns>The dynamic receive event identifier.</returns>
        /// <exception cref="ArgumentNullException"><paramref name="definition"/> is <see langword="null"/>.</exception>
        /// <exception cref="ArgumentException"><paramref name="invokeId"/> is null or empty.</exception>
        public string GetReceiveId(string invokeId)
        {
            ArgumentNullException.ThrowIfNull(definition);
            ArgumentException.ThrowIfNullOrEmpty(invokeId);
            return $"{definition.Tag}-receive-{invokeId}";
        }

        /// <summary>
        /// Derives the dynamic event id used to deliver response errors for <paramref name="invokeId"/>
        /// (<c>{tag}-receive-error-{invokeId}</c>).
        /// </summary>
        /// <param name="invokeId">The non-empty invocation identifier.</param>
        /// <returns>The dynamic receive-error event identifier.</returns>
        /// <exception cref="ArgumentNullException"><paramref name="definition"/> is <see langword="null"/>.</exception>
        /// <exception cref="ArgumentException"><paramref name="invokeId"/> is null or empty.</exception>
        public string GetReceiveErrorId(string invokeId)
        {
            ArgumentNullException.ThrowIfNull(definition);
            ArgumentException.ThrowIfNullOrEmpty(invokeId);
            return $"{definition.Tag}-receive-error-{invokeId}";
        }

        /// <summary>
        /// Derives the dynamic event id used to mark response stream completion for <paramref name="invokeId"/>
        /// (<c>{tag}-receive-stream-end-{invokeId}</c>).
        /// </summary>
        /// <param name="invokeId">The non-empty invocation identifier.</param>
        /// <returns>The dynamic receive-stream-end event identifier.</returns>
        /// <exception cref="ArgumentNullException"><paramref name="definition"/> is <see langword="null"/>.</exception>
        /// <exception cref="ArgumentException"><paramref name="invokeId"/> is null or empty.</exception>
        public string GetReceiveStreamEndId(string invokeId)
        {
            ArgumentNullException.ThrowIfNull(definition);
            ArgumentException.ThrowIfNullOrEmpty(invokeId);
            return $"{definition.Tag}-receive-stream-end-{invokeId}";
        }
    }
}
