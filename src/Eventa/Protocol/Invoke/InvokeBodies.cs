namespace Eventa.Protocol.Invoke;

/// <summary>
/// Carries the control fields for an invoke request or request-stream data frame (<c>{tag}-send</c>).
/// </summary>
/// <param name="InvokeId">The invocation identifier that correlates this frame.</param>
/// <param name="Content">
/// The opaque application request payload, left uninterpreted by the Invoke control layer.
/// </param>
/// <param name="IsReqStream">
/// <see langword="true"/> for every request-stream data chunk; omitted or <see langword="false"/>
/// for unary requests.
/// </param>
public sealed record SendBody(string InvokeId, object? Content = null, bool? IsReqStream = null);

/// <summary>
/// Carries the control fields for a request-stream terminal error frame (<c>{tag}-send-error</c>).
/// </summary>
/// <param name="InvokeId">The invocation identifier whose request stream failed.</param>
/// <param name="Content">
/// The opaque error payload, left uninterpreted by the Invoke control layer.
/// </param>
public sealed record SendErrorBody(string InvokeId, object? Content = null);

/// <summary>
/// Carries the control fields for a request-stream or response-stream normal completion frame
/// (<c>{tag}-send-stream-end</c> or <c>{tag}-receive-stream-end-{invokeId}</c>).
/// </summary>
/// <param name="InvokeId">The invocation identifier whose stream has ended.</param>
public sealed record StreamEndBody(string InvokeId);

/// <summary>
/// Carries the control fields for an explicit invoke abort frame (<c>{tag}-send-abort</c>).
/// </summary>
/// <param name="InvokeId">The invocation identifier to abort.</param>
/// <param name="Content">
/// Optional opaque abort reason payload, left uninterpreted by the Invoke control layer.
/// </param>
public sealed record AbortBody(string InvokeId, object? Content = null);

/// <summary>
/// Carries the control fields for a response value or stream chunk frame
/// (<c>{tag}-receive-{invokeId}</c>).
/// </summary>
/// <param name="InvokeId">The invocation identifier that correlates this response.</param>
/// <param name="Content">
/// The opaque application response payload, left uninterpreted by the Invoke control layer.
/// </param>
public sealed record ReceiveBody(string InvokeId, object? Content = null);

/// <summary>
/// Wraps the opaque error payload inside <see cref="ReceiveErrorBody"/> to match the
/// TypeScript 1.0.2 <c>content: { error }</c> control structure.
/// </summary>
/// <param name="Error">
/// The opaque error payload, left uninterpreted by the Invoke control layer.
/// </param>
public sealed record ErrorContent(object? Error = null);

/// <summary>
/// Carries the control fields for a terminal response error frame
/// (<c>{tag}-receive-error-{invokeId}</c>).
/// </summary>
/// <param name="InvokeId">The invocation identifier whose response failed.</param>
/// <param name="Content">The nested error container carrying the opaque error value.</param>
public sealed record ReceiveErrorBody(string InvokeId, ErrorContent Content);
