# Eventa for C#

[![Build and Test][build-test-src]][build-test-href]
[![Run Example][run-example-src]][run-example-href]
[![NuGet][nuget-src]][nuget-href]
[![License][license-src]][license-href]

Transport-agnostic, AOT-friendly events for .NET 10, with ergonomic request/response
and streaming invoke flows built on top of transport-neutral `Delivery` envelopes.

Use `Delivery` and `EventMessage` to submit opaque events to an `EventContext`, run
asynchronous listeners, or forward deliveries to other contexts. Each context suppresses
recently seen `deliveryId`s before invoking listeners, and Invoke runs directly on top
of `Delivery` using semantic `protocol=invoke` Media Type gating. See the
[guide to event delivery and forwarding][delivery-guide] and the
[compatibility specification][compatibility-design] for details.

## Overview

Eventa treats opaque `Delivery` envelopes as the shared routing boundary. Core routes
by exact ordinal event ID without decoding business payloads, while Invoke layers
request/response and streaming semantics on top using TypeScript 1.0.2 control shapes.

Eventa supports:

- Transport-neutral `Delivery` and `EventMessage` envelopes with authoritative `contentType` and hop budgets (`Forward()`).
- Local admission through `IDeliveryTarget.AcceptAsync` with atomic per-context recent-delivery duplicate suppression and fail-fast async listener completion.
- Application-facing `IEventContext` (`EmitAsync`, `Subscribe`, `CancellationToken`, `IDisposable`), kept separate from raw ingress (`IDeliveryTarget`).
- Unary request/response, request-stream to unary-response, server-streaming, and bidirectional streaming invokes on `Delivery` (`protocol=invoke`).
- All seven Invoke frame kinds (`send`, `send-error`, `send-stream-end`, `send-abort`, dynamic `receive`, nested `receive-error`, and `receive-stream-end`).
- Multi-responder unary and streaming invoke semantics.
- Delegate-equality handler registration identity with generation-safe disposers and retired-registration continuation for active invocations.
- Explicit cancellation via `CancellationToken`, bounded 1,024-entry early-abort tombstone tracking, and cooperative Context-death cleanup on `EventContext.Dispose()`.
- Native AOT compatibility (`IsAotCompatible=true`) with zero reflection in Core or Invoke.

## Requirements

- .NET 10 SDK
- A shell that can run `dotnet`

## Installation

Eventa is available on NuGet:

```sh
dotnet add package Eventa --prerelease
```

Package pages:

- <https://www.nuget.org/packages/Eventa/>

## Getting Started

To restore, build, test, and run the console examples locally:

```sh
dotnet restore Eventa.slnx --locked-mode
dotnet build Eventa.slnx --configuration Release --no-restore
dotnet test --project tests/Eventa.Tests.csproj --configuration Release --no-build
dotnet run --project examples/Eventa.Example/Eventa.Example.csproj --configuration Release --no-restore
```

The console example walks through basic Delivery events, cross-file contracts,
AOT-friendly dependency injection, unary invokes, server/client/bidirectional streaming
invokes, callback-style stream handlers, cancellation, context death, and explicit
delivery forwarding. See the [Delivery guide][delivery-guide] for a focused walkthrough.

## Event Delivery Example

```csharp
using Eventa;

const string runtimeContentType = "application/vnd.eventa.runtime-value; model=clr";

using EventContext context = new();
EventDefinition<MovePayload> moved = new("demo:move");

using var subscription = context.Subscribe(
    moved.Id,
    delivery =>
    {
        if (delivery.eventa.body is MovePayload payload)
        {
            Console.WriteLine($"{payload.X},{payload.Y}");
        }

        return Task.CompletedTask;
    });

await context.EmitAsync(runtimeContentType, new EventMessage(moved.Id, new MovePayload(10, 20)));

public sealed record MovePayload(int X, int Y);
```

`EventContext.EmitAsync` creates a `Delivery` with a generated `deliveryId` and
`Delivery.DefaultHopsRemaining` (32) hops and routes it locally. Use `Delivery.Restore`
and `IDeliveryTarget.AcceptAsync` when submitting existing deliveries, and
`delivery.Forward()` to derive a next-hop branch.

## Unary Invoke Example

```csharp
using Eventa;

using EventContext context = new();
InvokeEventDefinition<EchoResponse, EchoRequest> echo = new("demo:rpc:echo");

using var handler = context.RegisterInvokeHandler(
    echo,
    static (EchoRequest request, CancellationToken _) =>
        Task.FromResult(new EchoResponse(request.Input.ToUpperInvariant())));

var client = context.CreateInvokeClient(echo);
var result = await client.InvokeAsync(new EchoRequest("eventa"));

Console.WriteLine(result.Output); // EVENTA

public sealed record EchoRequest(string Input);

public sealed record EchoResponse(string Output);
```

Invoke definitions derive all seven protocol event IDs (`-send`, `-send-error`,
`-send-stream-end`, `-send-abort`, and dynamic `-receive-{invokeId}`,
`-receive-error-{invokeId}`, `-receive-stream-end-{invokeId}`). Invoke parses only its
control structure on deliveries carrying semantic `protocol=invoke` and never selects a
business codec implicitly.

## Streaming Invoke Example

```csharp
using System.Runtime.CompilerServices;

using Eventa;

using EventContext context = new();
InvokeEventDefinition<SyncUpdate, SyncRequest> sync = new("demo:rpc:sync");

using var handler = context.RegisterStreamHandler(sync, SyncJob);

var client = context.CreateStreamClient(sync);

await foreach (var update in client.InvokeAsync(new SyncRequest("import", 3)))
{
    Console.WriteLine(update);
}

static async IAsyncEnumerable<SyncUpdate> SyncJob(
    SyncRequest request,
    [EnumeratorCancellation] CancellationToken cancellationToken)
{
    for (var step = 1; step <= request.Steps; step++)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await Task.Yield();
        yield return new SyncProgress(step * 100 / request.Steps);
    }

    yield return new SyncCompleted(request.JobId);
}

public sealed record SyncRequest(string JobId, int Steps);

public abstract record SyncUpdate;

public sealed record SyncProgress(int Percent) : SyncUpdate;

public sealed record SyncCompleted(string JobId) : SyncUpdate;
```

Streaming invokes return `IAsyncEnumerable<TResponse>`. Handlers can be written
as async iterators or adapted from callback-style code with
`EventInvoke.ToStreamHandler`. Request streams (`IAsyncEnumerable<TRequest>`) are
supported on both `InvokeClient` and `InvokeStreamClient`.

## Project Layout

```text
.
+-- Eventa.slnx
+-- src/Eventa.csproj              # Eventa package project
+-- src/Eventa/                    # Core Delivery and Invoke P0 library source
+-- tests/Eventa.Tests.csproj      # xUnit v3 tests on Microsoft.Testing.Platform
+-- tests/Eventa/                  # Core Delivery and Invoke P0 tests
+-- examples/Eventa.Example/       # Console examples
+-- docs/                          # Guides, research specs, and RFCs
```

## Development

Useful commands:

```sh
dotnet restore Eventa.slnx --locked-mode
dotnet build Eventa.slnx --configuration Release --no-restore
dotnet test --project tests/Eventa.Tests.csproj --configuration Release --no-build
dotnet run --project examples/Eventa.Example/Eventa.Example.csproj --configuration Release --no-restore
```

The test project uses xUnit v3 with Microsoft.Testing.Platform. Package lock
files are checked in for restore reproducibility.

## TypeScript Relationship & Roadmap

Eventa started in TypeScript (`@moeru/eventa`) as an event-first way to express local
events, RPC, and streaming RPC across swappable transports. Eventa.NET adopts the same
Core routing and Invoke protocol semantics in idiomatic .NET (`Task<T>`,
`IAsyncEnumerable<T>`, `CancellationToken`, `IDisposable`).

- **Completed (P0):** Transport-neutral `Delivery`/`EventMessage` Core routing and the
  full Invoke P0 control protocol on top of `Delivery`.
- **Planned (P1):** Concrete transport adapters (WebSocket, Unix socket / Channels),
  explicit TypeScript 1.0.x wire compatibility profiles, retained-carrier transparent
  relay APIs, and optional AOT `System.Text.Json` typed body/error helpers.

Native TypeScript 1.0.x frames lack the `contentType` that `Delivery.Restore` requires.
Interoperability with those frames requires an explicit compatibility profile to supply
the content type and map the frame. See the [wire compatibility design][wire-compatibility].

## Security Note

Eventa forwards the payloads you emit. Validate data at process, network, and
trust boundaries before sending it to or accepting it from untrusted peers.

## License

[MIT][license-href]

[build-test-src]: https://github.com/moeru-ai/eventa.net/actions/workflows/build-test.yml/badge.svg
[build-test-href]: https://github.com/moeru-ai/eventa.net/actions/workflows/build-test.yml
[run-example-src]: https://github.com/moeru-ai/eventa.net/actions/workflows/run-example.yml/badge.svg
[run-example-href]: https://github.com/moeru-ai/eventa.net/actions/workflows/run-example.yml
[nuget-src]: https://img.shields.io/nuget/vpre/Eventa.svg?style=flat
[nuget-href]: https://www.nuget.org/packages/Eventa/
[license-src]: https://img.shields.io/github/license/moeru-ai/eventa.net.svg?style=flat
[license-href]: https://github.com/moeru-ai/eventa.net/blob/main/LICENSE
[delivery-guide]: https://github.com/moeru-ai/eventa.net/blob/main/docs/event-delivery.md
[compatibility-design]: https://github.com/moeru-ai/eventa.net/blob/main/docs/research/research-3-eventa-typescript-1.0.2-compatibility.md
[wire-compatibility]: https://github.com/moeru-ai/eventa.net/blob/main/docs/research/research-3-eventa-typescript-1.0.2-compatibility.md#47-compatibility-layers
