using System.Diagnostics.CodeAnalysis;

using Eventa.Protocol.Invoke;

namespace Eventa.Internal.Invoke;

/// <summary>
/// Performs semantic <c>protocol=invoke</c> gating, control-frame parsing, and opaque emission
/// helpers without choosing business codecs or invoking typed decoders implicitly.
/// </summary>
internal static class InvokeProtocol
{
    /// <summary>
    /// The media type emitted by local CLR Invoke clients and handlers.
    /// </summary>
    internal const string RuntimeContentType = "application/vnd.eventa.runtime-value; protocol=invoke";

    private const string ProtocolParameterName = "protocol";
    private const string InvokeProtocolValue = "invoke";

    /// <summary>
    /// Determines whether <paramref name="delivery"/> carries the semantic Media Type parameter
    /// <c>protocol=invoke</c>.
    /// </summary>
    /// <param name="delivery">The delivery whose authoritative content type is inspected.</param>
    /// <returns><see langword="true"/> when <c>protocol=invoke</c> is present; otherwise <see langword="false"/>.</returns>
    public static bool IsInvokeDelivery(Delivery delivery)
    {
        var protocol = DeliveryContentType.GetParameter(delivery.contentType, ProtocolParameterName);
        return string.Equals(protocol, InvokeProtocolValue, StringComparison.Ordinal);
    }

    /// <summary>
    /// Attempts to parse a <c>{tag}-send</c> control frame from <paramref name="delivery"/>.
    /// </summary>
    /// <param name="delivery">The delivery to inspect.</param>
    /// <param name="body">When this method returns <see langword="true"/>, the parsed send control body.</param>
    /// <returns><see langword="true"/> if the delivery is an Invoke send frame with a non-empty invoke id; otherwise <see langword="false"/>.</returns>
    public static bool TryParseSend(Delivery delivery, [NotNullWhen(true)] out SendBody? body)
    {
        if (
            IsInvokeDelivery(delivery)
            && delivery.eventa.body is SendBody sendBody
            && !string.IsNullOrEmpty(sendBody.InvokeId)
        )
        {
            body = sendBody;
            return true;
        }

        body = null;
        return false;
    }

    /// <summary>
    /// Attempts to parse a <c>{tag}-send-error</c> control frame from <paramref name="delivery"/>.
    /// </summary>
    /// <param name="delivery">The delivery to inspect.</param>
    /// <param name="body">When this method returns <see langword="true"/>, the parsed send-error control body.</param>
    /// <returns><see langword="true"/> if the delivery is an Invoke send-error frame with a non-empty invoke id; otherwise <see langword="false"/>.</returns>
    public static bool TryParseSendError(Delivery delivery, [NotNullWhen(true)] out SendErrorBody? body)
    {
        if (
            IsInvokeDelivery(delivery)
            && delivery.eventa.body is SendErrorBody errorBody
            && !string.IsNullOrEmpty(errorBody.InvokeId)
        )
        {
            body = errorBody;
            return true;
        }

        body = null;
        return false;
    }

    /// <summary>
    /// Attempts to parse a <c>{tag}-send-stream-end</c> control frame from <paramref name="delivery"/>.
    /// </summary>
    /// <param name="delivery">The delivery to inspect.</param>
    /// <param name="body">When this method returns <see langword="true"/>, the parsed stream-end control body.</param>
    /// <returns><see langword="true"/> if the delivery is an Invoke send-stream-end frame with a non-empty invoke id; otherwise <see langword="false"/>.</returns>
    public static bool TryParseSendStreamEnd(Delivery delivery, [NotNullWhen(true)] out StreamEndBody? body)
    {
        if (
            IsInvokeDelivery(delivery)
            && delivery.eventa.body is StreamEndBody endBody
            && !string.IsNullOrEmpty(endBody.InvokeId)
        )
        {
            body = endBody;
            return true;
        }

        body = null;
        return false;
    }

    /// <summary>
    /// Attempts to parse a <c>{tag}-send-abort</c> control frame from <paramref name="delivery"/>.
    /// </summary>
    /// <param name="delivery">The delivery to inspect.</param>
    /// <param name="body">When this method returns <see langword="true"/>, the parsed abort control body.</param>
    /// <returns><see langword="true"/> if the delivery is an Invoke abort frame with a non-empty invoke id; otherwise <see langword="false"/>.</returns>
    public static bool TryParseSendAbort(Delivery delivery, [NotNullWhen(true)] out AbortBody? body)
    {
        if (
            IsInvokeDelivery(delivery)
            && delivery.eventa.body is AbortBody abortBody
            && !string.IsNullOrEmpty(abortBody.InvokeId)
        )
        {
            body = abortBody;
            return true;
        }

        body = null;
        return false;
    }

    /// <summary>
    /// Attempts to parse a correlated <c>{tag}-receive-{invokeId}</c> control frame from
    /// <paramref name="delivery"/>, silently rejecting body/dynamic invoke-id mismatches.
    /// </summary>
    /// <param name="delivery">The delivery to inspect.</param>
    /// <param name="expectedInvokeId">The invocation identifier expected from the dynamic event id.</param>
    /// <param name="body">When this method returns <see langword="true"/>, the correlated receive body.</param>
    /// <returns><see langword="true"/> if the delivery is a valid correlated receive frame; otherwise <see langword="false"/>.</returns>
    public static bool TryParseReceive(
        Delivery delivery,
        string expectedInvokeId,
        [NotNullWhen(true)] out ReceiveBody? body
    )
    {
        if (
            IsInvokeDelivery(delivery)
            && delivery.eventa.body is ReceiveBody receiveBody
            && string.Equals(receiveBody.InvokeId, expectedInvokeId, StringComparison.Ordinal)
        )
        {
            body = receiveBody;
            return true;
        }

        body = null;
        return false;
    }

    /// <summary>
    /// Attempts to parse a correlated <c>{tag}-receive-error-{invokeId}</c> control frame from
    /// <paramref name="delivery"/>, silently rejecting body/dynamic invoke-id mismatches.
    /// </summary>
    /// <param name="delivery">The delivery to inspect.</param>
    /// <param name="expectedInvokeId">The invocation identifier expected from the dynamic event id.</param>
    /// <param name="body">When this method returns <see langword="true"/>, the correlated receive-error body.</param>
    /// <returns><see langword="true"/> if the delivery is a valid correlated receive-error frame; otherwise <see langword="false"/>.</returns>
    public static bool TryParseReceiveError(
        Delivery delivery,
        string expectedInvokeId,
        [NotNullWhen(true)] out ReceiveErrorBody? body
    )
    {
        if (
            IsInvokeDelivery(delivery)
            && delivery.eventa.body is ReceiveErrorBody errorBody
            && errorBody.Content is not null
            && string.Equals(errorBody.InvokeId, expectedInvokeId, StringComparison.Ordinal)
        )
        {
            body = errorBody;
            return true;
        }

        body = null;
        return false;
    }

    /// <summary>
    /// Attempts to parse a correlated <c>{tag}-receive-stream-end-{invokeId}</c> control frame from
    /// <paramref name="delivery"/>, silently rejecting body/dynamic invoke-id mismatches.
    /// </summary>
    /// <param name="delivery">The delivery to inspect.</param>
    /// <param name="expectedInvokeId">The invocation identifier expected from the dynamic event id.</param>
    /// <param name="body">When this method returns <see langword="true"/>, the correlated stream-end body.</param>
    /// <returns><see langword="true"/> if the delivery is a valid correlated receive-stream-end frame; otherwise <see langword="false"/>.</returns>
    public static bool TryParseReceiveStreamEnd(
        Delivery delivery,
        string expectedInvokeId,
        [NotNullWhen(true)] out StreamEndBody? body
    )
    {
        if (
            IsInvokeDelivery(delivery)
            && delivery.eventa.body is StreamEndBody endBody
            && string.Equals(endBody.InvokeId, expectedInvokeId, StringComparison.Ordinal)
        )
        {
            body = endBody;
            return true;
        }

        body = null;
        return false;
    }

    /// <summary>
    /// Projects an already-materialized runtime content value to <typeparamref name="T"/> without
    /// invoking any codec, serializer, or business type conversion.
    /// </summary>
    /// <typeparam name="T">The target CLR payload type expected by the typed endpoint.</typeparam>
    /// <param name="content">The opaque content object carried in the Invoke control body.</param>
    /// <param name="value">When this method returns <see langword="true"/>, the projected value.</param>
    /// <returns><see langword="true"/> if <paramref name="content"/> is assignable to <typeparamref name="T"/>; otherwise <see langword="false"/>.</returns>
    public static bool TryExtractTypedContent<T>(object? content, out T value)
    {
        if (content is T typed)
        {
            value = typed;
            return true;
        }

        if (content is null && default(T) is null)
        {
            value = default!;
            return true;
        }

        value = default!;
        return false;
    }

    /// <summary>
    /// Converts an opaque error payload into an <see cref="Exception"/> for CLR task or stream
    /// faulting without inspecting arbitrary business objects.
    /// </summary>
    /// <param name="errorPayload">The opaque error value carried by <c>send-error</c> or <c>receive-error</c>.</param>
    /// <returns>The original <see cref="Exception"/> if supplied, or a fallback <see cref="InvalidOperationException"/>.</returns>
    public static Exception ToException(object? errorPayload)
    {
        if (errorPayload is Exception exception) return exception;
        if (errorPayload is string message) return new InvalidOperationException(message);

        return new InvalidOperationException("Invoke failed with a non-exception error payload.");
    }

    /// <summary>
    /// Emits an Invoke control frame onto <paramref name="context"/> using <see cref="RuntimeContentType"/>.
    /// </summary>
    /// <param name="context">The target event context.</param>
    /// <param name="eventId">The derived Invoke protocol event identifier.</param>
    /// <param name="body">The Invoke control body to attach to the emitted <see cref="EventMessage"/>.</param>
    /// <returns>The task returned by <see cref="IEventContext.EmitAsync"/>.</returns>
    public static Task EmitAsync(IEventContext context, string eventId, object body)
    {
        return context.EmitAsync(RuntimeContentType, new EventMessage(eventId, body));
    }

    /// <summary>
    /// Starts an invoke frame emission synchronously and observes any asynchronous fault so
    /// fire-and-forget control signals (such as abort or handler response emission) never leave
    /// unobserved task exceptions.
    /// </summary>
    /// <param name="context">The target event context.</param>
    /// <param name="eventId">The derived Invoke protocol event identifier.</param>
    /// <param name="body">The Invoke control body to emit.</param>
    public static void EmitAndObserve(IEventContext context, string eventId, object body)
    {
        Task emitTask;
        try
        {
            emitTask = EmitAsync(context, eventId, body);
        }
        catch
        {
            return;
        }

        if (emitTask.IsCompletedSuccessfully) return;

        _ = ObserveFaultAsync(emitTask);
    }

    /// <summary>
    /// Awaits <paramref name="task"/> and consumes any exception so background control emissions
    /// never raise unobserved task exceptions.
    /// </summary>
    /// <param name="task">The pending task whose terminal state should be observed.</param>
    /// <returns>A task that always completes without propagating exceptions.</returns>
    public static async Task ObserveFaultAsync(Task task)
    {
        try
        {
            await task.ConfigureAwait(false);
        }
        catch
        {
            // Control-path observation prevents unobserved task exceptions without altering
            // already-settled caller or handler states.
        }
    }
}
