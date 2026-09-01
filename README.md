# spire-actor

**Generic async actor runtime for Rust — `Actor`, `ServiceRegistry`, `ActorSystem`,
`Subsystem`, `ChildActor`.**

`spire-actor` is a small, domain-agnostic message-passing concurrency library built on
Tokio. It provides everything you need to build services out of isolated actors that
communicate through typed mailboxes — with no business-domain types imposed.

| | |
|---|---|
| Version | 0.1.0 |
| Edition | 2021 |
| License | GPL-3.0-or-later |
| Dependencies | `tokio`, `serde`, `serde_json`, `thiserror`, `async-trait` |

## Highlights

- **Actors** — implement the `Actor` trait (a message enum + `handle`) and run it as a
  Tokio task with an `mpsc` mailbox.
- **Type-safe registry** — register named `mpsc::Sender<M>` values and `Arc<T>` shared
  services; lookups are `TypeId`-checked, so a caller can never get a sender of the
  wrong message type.
- **ActorSystem** — spawns actors onto the ambient Tokio runtime and owns a shared
  `ServiceRegistry`.
- **Subsystems** — group related actors into one functional domain, exposed to the rest
  of the system through the registry only.
- **Child actor systems** — a modular actor that wraps its own internal `ActorSystem`,
  with lazy (`spawn_child`) or eager (`spawn_child_eager`) initialization.

## Quick start

Add to `Cargo.toml`:

```toml
[dependencies]
spire-actor = "0.1"
tokio = { version = "1", features = ["full"] }
async-trait = "0.1"
```

```rust
use async_trait::async_trait;
use spire_actor::{Actor, ActorSystem, Responder};
use tokio::sync::oneshot;

enum CounterMsg { Increment, Get(Responder<i32>) }

struct Counter { value: i32 }

#[async_trait]
impl Actor for Counter {
    type Message = CounterMsg;
    async fn handle(&mut self, msg: CounterMsg) {
        match msg {
            CounterMsg::Increment => self.value += 1,
            CounterMsg::Get(reply) => { let _ = reply.send(Ok(self.value)); }
        }
    }
}

#[tokio::main]
async fn main() {
    let system = ActorSystem::new();
    let (tx, _handle) = system.spawn(Counter { value: 0 });

    let _ = tx.send(CounterMsg::Increment).await;
    let (reply_tx, reply_rx) = oneshot::channel();
    let _ = tx.send(CounterMsg::Get(reply_tx)).await;
    assert_eq!(reply_rx.await.unwrap().unwrap(), 1);
}
```

## Concepts at a glance

| Concept | What it is |
|---|---|
| `Actor` | A message-driven component; owns a mailbox, handles one message at a time. |
| `ActorSystem` | Spawns actors onto the Tokio runtime and owns a shared service registry. |
| `ServiceRegistry` | Named, type-checked store of actor senders and shared services. |
| `Subsystem` | A cohesive group of actors sharing one functional domain. |
| `ChildActor` | An actor that internally owns its own mini actor-system. |

## Documentation

- [01 — Concepts & Architecture](docs/01-concepts-and-architecture.md)
- [02 — API Reference](docs/02-api-reference.md)
- [03 — Usage & Examples](docs/03-usage-and-examples.md)
- [04 — Best Practices](docs/04-best-practices.md)

## Runnable examples

Run the complete programs referenced by the docs:

```
cargo run --example 01_minimal_actor
cargo run --example 02_service_registry
cargo run --example 03_subsystem
cargo run --example 04_child_system
```

## License

GPL-3.0-or-later © 2026 NatureSense
