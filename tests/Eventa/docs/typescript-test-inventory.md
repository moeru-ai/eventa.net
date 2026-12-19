# Eventa TS Test Inventory

Status labels:

- `covered` — current C# tests cover the scenario, following Research 3 §4 and §7
- `adapted` — current C# tests exercise the same behavior through a .NET-idiomatic API shape
- `deferred` — the TS scenario belongs to P1 or has no current C# public API equivalent
- `excluded` — intentionally excluded from Eventa.NET per Research 3 §5.4
- `extra` — C#-specific contract coverage beyond TS 1.0.2

## Core & Delivery alignment (Research 3 §7.1–7.6)

### `context.test.ts` / `internal.test.ts`

Status: `covered` + `adapted` + `deferred`
Current C# targets: `DeliveryTests.cs`, `DeliveryIngressTests.cs`, `DeliveryBoundaryTests.cs`, `Internal/DeliveryContentTypeTests.cs`

- Covered: immutable `Delivery` and `EventMessage` invariants, `Create`/`Restore`/`Forward()`, hop-budget decrement and zero-hop local dispatch, atomic per-context recent-delivery duplicate suppression (10,000-ID capacity, 5-minute TTL, expiry/eviction readmission, independent duplicate completion, seen-not-rolled-back on failure), fail-fast async listener completion with later-fault observation, canceled listener tasks faulting `AcceptAsync`, opaque body reference preservation, authoritative `Delivery.contentType` (ignoring `BinaryData.MediaType`), and RFC 9110 Media Type validation and semantic parameter lookup.
- Deferred (P1 / optional ergonomics): `once()`, bulk/handler-specific `off()`, glob `MatchExpression` (`matchBy`), public routing configuration options, and `pipeChannel`/`linkChannel` helpers.
- Excluded: `routing.onDiagnostic` / `hops-exhausted` callback hook.

## Invoke & Streaming alignment (Research 3 §7.7)

### `invoke.test.ts`

Status: `covered` + `extra` + `deferred`
Current C# targets: `InvokeTests.cs`, `InvokeProtocolTests.cs`, `InvokeAbortAndLifecycleTests.cs`, `InvokeRegistrationLifecycleTests.cs`, `InvokeMultiResponderTests.cs`

- Covered: unary request/response, sync lazy context factory, request-stream to unary-response (including empty and terminal-first `send-stream-end` / `send-error`), exact exception propagation, `isReqStream: true` on request-stream chunks, dynamic response event IDs (`-receive-{invokeId}`, `-receive-error-{invokeId}`, `-receive-stream-end-{invokeId}`) + body `invokeId` verification, silent local ignoring of dynamic/body ID conflicts while generic Core/relay remain opaque, `protocol=invoke` semantic Media Type gating, explicit abort with handler notification, early abort and abort overtaking with 1,024-entry oldest-eviction tombstone tracking, late-frame suppression, Context death (`EventContext.Dispose()`) without fabricating `send-abort`, unary multi-responder first-valid-result semantics without cancelling losing responders, and delegate-equality handler registration identity (static and instance methods).
- Extra C# contract: generation-safe duplicate-registration disposers (stale disposers never affect re-registered generations even with sibling handlers), retired-registration continuation for already-materialized request streams (chunks, `send-error`, `send-stream-end`, `send-abort`, and Context death), and overlapping retired/new generation isolation without duplicate materialization.
- Deferred: async lazy context, `undefineInvokeHandler()` bulk removal.

### `stream.test.ts`

Status: `covered` + `extra`
Current C# targets: `StreamTests.cs`, `InvokeProtocolTests.cs`, `InvokeAbortAndLifecycleTests.cs`, `InvokeMultiResponderTests.cs`

- Covered: server-streaming, bidirectional streaming, sync lazy context factory, `ToStreamHandler`, concurrent stream isolation, empty response streams, partial-stream and immediate handler failures with chunk-before-terminal ordering, request-stream `send-error` propagation, streaming multi-responder interleaved chunks and first-valid-terminal completion without cancelling other responders, explicit cancellation, early abort without activating handlers on abort alone, and Context death without emitting `send-abort`.
- Extra C# contract: consumer early `IAsyncEnumerator.DisposeAsync()` cleans up subscriptions, cancels outbound request-stream pumping, prevents late requests/reinvocation, and emits `send-abort`; request producers can safely register cancellation callbacks after client cancellation.

### `invoke-shared.test.ts`

Status: `adapted`
Current C# targets: `DefinitionConstructionTests.cs`, `InvokeEventDefinitionTests.cs`

- Adapted to C# by validating all seven tag-derived event IDs, dynamic response ID helpers (`GetReceiveId`, `GetReceiveErrorId`, `GetReceiveStreamEndId`), and generated uniqueness without adding a numeric `InvokeEventType` wire field.

### `invoke-remote-methods.test.ts`

Status: `excluded`
Current C# target: none

- Dynamic function-stub RPC proxies are excluded per Research 3 §5.4.

### `channel.test.ts` & `adapters/*`

Status: `deferred` / `excluded`
Current C# target: none (P1 scope)

- Concrete .NET transport adapters (WebSocket, Unix socket / Delivery-based Channels), TS 1.0.x wire compatibility profiles, retained-carrier relay APIs, and JSON typed/error helpers are deferred to P1 per Research 3 §5.3.
- Browser/JS-host-only adapters (`BroadcastChannel`, Web Workers, `window-message`, Electron, Tauri, `EventEmitter`, `EventTarget`, `withTransfer`) are excluded per Research 3 §5.4.

## Internal & Helper Coverage

- `IdiomaticApiTests.cs`: smoke coverage for constructor-first definitions and context extension methods (`CreateInvokeClient`, `RegisterInvokeHandler`, `CreateStreamClient`, `RegisterStreamHandler`).
- `Internal/Invoke/InvokeSessionEngineTests.cs`: inline/queued send-fault handling without abort emission and Context-death termination without abort emission for both unary and stream engines.
- `Internal/AsyncSignalQueueTests.cs`: queue completion, faulting, early-dispose cleanup, ignored consumer cancellation, and concurrent completion.
- `Internal/RunOnceActionTests.cs`, `Internal/DeferredDisposableTests.cs`, `IdGeneratorTests.cs`: internal helper and ID generator baselines.
