---
title: spire-actor — Concepts & Architecture
description: Core concepts, glossary, and architecture of the spire-actor async actor runtime (Actor, ActorSystem, ServiceRegistry, ChildActorSystem).
tags: [spire-actor, concepts, architecture, actors, concurrency, rust, tokio]
---

# spire-actor — Concepts & Architecture

## Overview

`spire-actor` is a generic async actor runtime for Rust services. It implements
message-passing concurrency: every component is an *actor* that owns a mailbox, and
actors interact only by sending typed messages to each other. The crate is deliberately
free of domain types — it knows nothing about knowledge graphs, embeddings, LLMs, build
systems, or UI. Higher-level platforms (`spire-core`, `spire-code`) are expected to build
on top of it.

## Glossary

| Term | Definition |
|---|---|
| Actor | A `Send + 'static` component implementing the `Actor` trait. Owns a mailbox and processes one message at a time. |
| Message | The `Actor::Message` associated type — an `mpsc` payload type describing everything the actor can be asked to do. |
| Mailbox | The bounded Tokio `mpsc::Receiver<Message>` that the actor's task drains. |
| Sender | The `mpsc::Sender<Message>` used to enqueue messages into an actor's mailbox. Cloning it shares access; dropping the last sender closes the mailbox. |
| Responder | A one-shot reply channel (`oneshot::Sender<Result<T, ActorError>>`) carried inside a message so the caller can await the actor's answer. |
| ServiceRegistry | A thread-safe, name-keyed store of actor senders and shared services, with `TypeId`-checked lookups. |
| ActorSystem | A container that spawns actors onto the ambient Tokio runtime and owns a shared `ServiceRegistry`. |
| ChildActorSystem | An actor that internally wraps its own mini `ActorSystem`; looks like one actor from the outside, contains many inside. |
| ChildSystemContext | The context handed to a `ChildActorSystem` at init; used to spawn inner actors and look up parent services. |
| Type-checked lookup | Registry lookups compare `TypeId`; requesting `Sender<M>` returns `None` unless the stored value really is `Sender<M>`. |
| Lazy init | `ChildActorSystem::init` runs on the first message (default `spawn_child_system`). |
| Eager init | `ChildActorSystem::init` runs immediately at spawn (`spawn_child_system_eager`), so missing services fail fast at startup. |

## Architecture

```
                      ┌─────────────────────────────────────────┐
                      │              ActorSystem               │
                      │   owns  ┌─────────────────────────┐    │
                      │         │     ServiceRegistry     │    │
                      │         │  senders: name → sender │    │
                      │         │  services: name → Arc<T>│    │
                      │         └─────────────────────────┘    │
                      └───────┬───────────────────┬────────────┘
                              │ spawn             │ register
                    ┌─────────▼─────────┐   ┌─────▼──────────────┐
                    │    Actor A        │   │  registered in the │
                    │  mailbox → handle │   │  ServiceRegistry   │
                    └───────────────────┘   └────────────────────┘

   ChildActorSystem (one mailbox to the outside)
       └── internal ActorSystem
             ├── inner Actor X
             └── inner Actor Y
```

### Grouping actors

An `ActorSystem` is a graph of actors. The only grouping *construct* is the
`ChildActorSystem`; everything else is just plain actors registered by name.

- **Flat** — spawn several plain `Actor`s and register each sender by name; every
  actor is reachable through the registry and lives until its senders are dropped.
- **Nested** — build a `ChildActorSystem`: one mailbox to the outside, many private
  inner actors inside. Dropping it aborts them (`ChildSystemContext::drop`).

Grouping is a construction choice, not a separate runtime concept — a child actor
system is just an actor built from other actors.

### Message flow

1. A caller obtains an actor's `mpsc::Sender<M>` — from `ActorSystem::spawn`, a
   registry lookup, or a cached struct field.
2. The caller sends a message: `sender.send(msg).await`.
3. The actor's Tokio task receives it from the mailbox and calls `self.handle(msg).await`.
4. If the message carries a `Responder<T>`, the actor sends `Ok(value)` (or
   `Err(ActorError)`) back through the one-shot channel and the caller awaits it.

### Lifecycle rules

- An actor's task runs until **all** senders to its mailbox are dropped; then
  `recv()` returns `None` and the loop exits.
- `ChildSystemContext::drop` aborts every inner actor task when the child system ends.
- A `ChildActorSystem` spawned with `spawn_child_system` runs `init` exactly once, on the first
  message; `spawn_child_system_eager` runs it once at spawn time instead.

