---
title: spire-actor — Best Practices & Recommendations
description: Recommended patterns, anti-patterns, and design guidance for spire-actor — caching, init strategy, shutdown, channel sizing, grouping actors.
tags: [spire-actor, best-practices, recommendations, patterns]
---

# spire-actor — Best Practices & Recommendations

## 1. Cache service senders at init, never per message

Registry lookups take a `Mutex` and perform a downcast. Look services up once — in
`ChildActorSystem::init` or in an actor's constructor — and store
the `mpsc::Sender<M>` in a struct field. Calling `registry.get(...)` or
`ctx.service(...)` on the hot message path adds lock contention and downcast overhead
to every message.

## 2. Prefer eager init for fail-fast startup

`spawn_child_system_eager` runs `ChildActorSystem::init` immediately, so a missing service or a
misspelled name surfaces as an error at startup instead of on the first message. Use
lazy `spawn_child_system` only when you deliberately defer setup until first use.

## 3. Trust the registry's type safety

Registry lookups are `TypeId`-checked. If `get::<M>("name")` returns `None` for a name
you know was registered, the stored value has a different message type (or the name is
wrong). The `None` is the runtime type-error surface — check the message type first.

## 4. Understand shutdown semantics

- An actor task ends when the **last sender** to its mailbox is dropped; `recv()`
  then returns `None` and the loop exits.
- Dropping a `JoinHandle` only detaches the task — it keeps running.
- `ChildSystemContext::drop` **aborts** all inner actor tasks. If inner actors need graceful
  shutdown, design your own drain message instead of relying on task completion.

## 5. One message enum per actor, shaped for the handler

Give each actor a single `Message` enum whose variants carry everything `handle`
needs: values plus a `Responder<T>` when a reply is required. Keep variants small and
domain-local; the enum is the actor's public contract.

## 6. Grouping actors: flat vs. nested

An `ActorSystem` is a graph of actors. There is one grouping construct — the
`ChildActorSystem` — plus the plain, flat style of spawning actors by name.

- **Flat** — spawn several `Actor`s with `ActorSystem::spawn` and register each
  actor's sender on the shared registry. Every actor is reachable by name; they
  live until their senders are dropped.
- **Nested** — build a `ChildActorSystem` from several private actors: it presents
  one external mailbox and owns its inner actors' lifetime (dropping it aborts
  them via `ChildSystemContext::drop`).

| Situation | Use |
|---|---|
| A single standalone component | `Actor` spawned by `ActorSystem::spawn` |
| Several independent components reached by name | plain `Actor`s + `ServiceRegistry` lookups |
| A component that internally decomposes into actors but looks like one actor outside | `ChildActorSystem` + `ChildSystemContext` |
| Late-bound wiring shared across many components | `ServiceRegistry` + named lookups |

Grouping is a construction choice, not a separate runtime concept — a child actor
system is just an actor built from other actors.

## 7. Channel capacity

`ActorSystem::spawn` uses a bounded mailbox with capacity 32. Senders `.await` when
the mailbox is full. For bursty producers or slow handlers, build your own channel
with a larger capacity and pass it to `actor.spawn(rx)`.

## 8. Name services consistently

Service names are plain strings. Adopt a stable scheme (e.g., `"domain.component"`)
and document it, because lookups are by name and names are the only key.

## 9. Reply with `ActorError`

Use `ActorError` as the reply error type for `Responder<T>`. `Io` and
`Serialization` auto-convert with `?` via `From`; use the descriptive `String`-based
variants (`Internal`, `SetupFailed`, `SendError`, `RecvError`) for domain failures.

## Anti-patterns

- ❌ Looking up services on every message — registry lock contention on the hot path.
- ❌ Ignoring `register`/`register_service` errors — a second component registering the
  same name silently shadows the first.
- ❌ Assuming a dropped `JoinHandle` stops the task — it only detaches it.
- ❌ Relying on graceful completion of inner actors — they are aborted on drop.

## Design notes

- Keep `spire-actor` domain-free: LLM, tool, build, and UI types belong in the crates
  that own them (`spire-core`, `spire-code`).
- The registry boundary means the coordinator never reaches into an
  actor's internals — all cross-actor communication flows through the registry.
- Prefer request/reply (`Responder<T>`) for anything that needs an answer; reserve
  fire-and-forget sends for events where the caller must not block.

