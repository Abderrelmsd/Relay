# Relay

A persistent outbox for reliable asynchronous delivery. You enqueue a message; Relay stores it durably and delivers it to a named destination, with retries, backoff, circuit breaking, dead-lettering and per-key ordering.

Enqueue inside your own Postgres transaction (`EnqueueInTransactionAsync`) or, with the **Relay.Wolverine** package, from a Wolverine handler; **Relay owns everything after that**: claiming, retrying, breaking, dead-lettering and ordering. Payloads are opaque bytes, and Relay never looks inside them.

Use it for anything that must survive crashes and outages, such as emails, webhooks and calls to flaky systems.

## Install

```bash
dotnet add package Abderrelmsd.Relay
```

## Quick start

```csharp
services.AddRelay(o => o.MaxAttempts = 8);
services.AddRelayPostgres(dataSource);                     // or the in-memory default for development and tests
services.AddRelayDestination("email", async (msg, ct) => await SendAsync(msg.Payload, ct));
services.AddRelayDispatcher();                             // the background delivery loop

// Producer: durable, and idempotent by MessageId
await outbox.EnqueueAsync(new RelayEnvelope { Destination = "email", Payload = bytes, OrderingKey = "user-42" });

// Or through Wolverine (the Relay.Wolverine package), so the hand-off commits with your business transaction:
builder.UseWolverine(opts => opts.IncludeRelay());        // also reference WolverineFx.RuntimeCompilation, or pre-generate handler code
await bus.PublishAsync(new EnqueueRelayMessage("email", bytes, OrderingKey: "user-42"));
```

## Delivery guarantees

Delivery is **at-least-once**, so destinations must be idempotent. `message.Id` is stable across attempts; use it to de-duplicate.

Claims carry a lease (2 minutes by default). If a worker crashes, its messages are re-claimed after the lease expires. Completing, retrying or dead-lettering is fenced by the worker id, so a slow, stale worker cannot overwrite the result of the worker that took over.

## What a destination can do when it fails

| In the handler | Result |
|---|---|
| Throw any exception | Transient: retry with exponential backoff and jitter, capped by `MaxDelay` |
| Throw `RelayPermanentFailureException` | Dead-letter immediately |
| Throw `RelayRetryAfterException(delay)` | Retry at the time you choose |

## Ordering

Messages with the same `(Destination, OrderingKey)` are delivered strictly in the order they were enqueued, one at a time. A failing message at the head **blocks its key** until it succeeds or is dead-lettered; dead-lettering it unblocks the key. Keys are scoped per destination.

## Circuit breaker

Relay tracks consecutive transient failures per destination name. By default the state is per process; see [Shared breaker state](#shared-breaker-state). At `CircuitFailureThreshold` it stops claiming that destination for `CircuitBreakDuration`, releases blocked messages without counting an attempt, and then lets one probe through. Permanent failures do not count against the destination.

A destination can serve a whole family of names through `Handles(name)`, for example `webhook:{endpointId}`, so each name gets its own breaker and ordering scope.

### Shared breaker state

With several dispatcher instances, per-process breakers open after about `threshold x instances` failures and probe once per instance. `AddRelayPostgresBreakers(dataSource)` (call it before `AddRelay`) moves the state to Postgres, so every instance sees the same failure count, the time the circuit opened and the probe slot:

- a failing destination opens after `CircuitFailureThreshold` failures across the whole cluster;
- after the break, one instance at a time holds the probe slot, claimed with a single conditional `UPDATE`;
- a probe slot that is never released (the holder crashed) is free again after `LeaseDuration`;
- a closed destination costs no extra query per message: each pass reads one snapshot of the breaker table, and only destinations that are not clean are checked individually.

Create the table once with `PostgresBreakerStore.EnsureSchemaAsync()` or apply `PostgresBreakerStore.SchemaFor("relay_breakers")` in a migration. The store uses the time the calling process passes in, so keep instance clocks within a few seconds of each other. Implement `IBreakerStore` to keep the state somewhere else.

## Dead letters

Failed attempts are appended to an attempt log while a message is retried; successful messages are deleted and leave nothing behind. Dead letters keep their attempt log. `IRelayAdmin` lists, requeues and purges them.

## Transactional enqueue

On Postgres, enqueue inside your own transaction so the message commits with your data:
`PostgresRelayStore.EnqueueInTransactionAsync(connection, transaction, message)`.

## Several stores

A product with several databases (one per cluster, say) keeps a Relay table in each: `AddRelayPostgresStore(dataSource, "schema.table")`
once per database. One dispatcher drains them all; messages enqueued without a transaction go to the first store, and
transactional ones go into whichever database their connection is on: `PostgresRelayStore.EnqueueInTransactionAsync(connection, transaction, message, table)`.
The admin API lists, requeues and purges across stores and sums their stats. A store's table defaults to `relay_messages`;
`SchemaSql` gives the DDL for its own name.

## Stores

`IRelayStore` is the contract, and the in-memory store is its reference implementation. The Postgres store implements the same rules in one SQL statement using `FOR UPDATE SKIP LOCKED`. The Postgres integration tests need Docker and are skipped without it.

## Configuration

Section `Relay`.

| Option | Default | Meaning |
|---|---|---|
| `MaxAttempts` | `8` | Attempts before a message is dead-lettered |
| `BaseDelay` / `MaxDelay` | `5 s` / `1 h` | Backoff bounds |
| `LeaseDuration` | `2 min` | How long a claim lasts before another worker may take it |
| `BatchSize` | `50` | Messages claimed per poll |
| `MaxConcurrency` | `8` | Simultaneous deliveries |
| `PollInterval` | `1 s` | Wait when there is nothing to deliver |
| `CircuitFailureThreshold` | `5` | Consecutive failures that open a destination's circuit |
| `CircuitBreakDuration` | `1 min` | How long the circuit stays open |
| `WorkerId` | generated | Identifies this worker for fencing |

## Depends on

Nothing else from this set of packages. `TenantId` on a message is an optional plain string; hosts add tenancy as they need it.
