---
title: spire-actor — Usage & Examples
description: Runnable usage examples for spire-actor — minimal actor, request/reply, service registry, subsystem, child actor system.
tags: [spire-actor, usage, examples, how-to]
---

# spire-actor — Usage & Examples

Each example below is a complete, runnable program. The full source lives in
`examples/` and can be executed with `cargo run --example <name>`.

| File | Demonstrates |
|---|---|
| `examples/01_minimal_actor.rs` | Minimal actor, spawn, fire-and-forget, request/reply |
| `examples/02_service_registry.rs` | Sender + shared-service registration, type-checked lookups |
| `examples/03_subsystem.rs` | Grouping actors into a `Subsystem`, registry-only access |
| `examples/04_child_system.rs` | Child actor systems — lazy vs eager init |

## Example 1 — Minimal actor with request/reply

Define a message enum and an actor; spawn it on an `ActorSystem`; send messages and
await replies through a `Responder`.

```rust
use async_trait::async_trait;
use spire_actor::{Actor, ActorSystem, ActorError, Responder};
use tokio::sync::oneshot;

enum CounterMsg {
    Increment,
    Get(Responder<i32>),
}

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

    let _ = tx.send(CounterMsg::Increment).await;            // fire-and-forget

    let (reply_tx, reply_rx) = oneshot::channel();
    let _ = tx.send(CounterMsg::Get(reply_tx)).await;        // request/reply
    let reply: Result<i32, ActorError> = reply_rx.await.unwrap();
    assert_eq!(reply.unwrap(), 1);
}
```

Key points:

- `spawn` returns `(mpsc::Sender<Message>, JoinHandle<()>)`.
- A `Responder<T>` is a `oneshot::Sender<Result<T, ActorError>>`; the actor replies
  with `Ok(value)` or `Err(ActorError)`.
- The actor handles messages sequentially inside its own task.

## Example 2 — Service registry: senders and shared services

Register an actor's sender under a name, look it up with the correct type, observe
that a wrong message type yields `None`, and register a shared `Arc<T>` service.

```rust
use std::sync::Arc;
use async_trait::async_trait;
use spire_actor::{Actor, ActorSystem, ServiceRegistry};
use tokio::sync::{mpsc, oneshot};

enum TickMsg { Ping(oneshot::Sender<&'static str>) }

struct Tick;

#[async_trait]
impl Actor for Tick {
    type Message = TickMsg;
    async fn handle(&mut self, msg: TickMsg) {
        if let TickMsg::Ping(reply) = msg { let _ = reply.send("pong"); }
    }
}

/// A message type `Tick` does NOT accept — proves type-checked lookups.
enum WrongMsg {}

#[tokio::main]
async fn main() {
    // 1) Actor sender as a named service.
    let system = ActorSystem::new();
    let (tx, _handle) = system.spawn(Tick);
    system.register("tick", tx).unwrap();

    let got: mpsc::Sender<TickMsg> = system.registry().get("tick").unwrap();
    let (reply_tx, reply_rx) = oneshot::channel();
    let _ = got.send(TickMsg::Ping(reply_tx)).await;
    assert_eq!(reply_rx.await.unwrap(), "pong");

    let wrong: Option<mpsc::Sender<WrongMsg>> = system.registry().get("tick");
    assert!(wrong.is_none()); // wrong message type => None

    // 2) Shared service (Arc<T>), keyed by T (not Arc<T>).
    let registry = ServiceRegistry::new();
    let config: Arc<String> = Arc::new("dev".to_string());
    registry.register_service("config", config.clone()).unwrap();
    assert_eq!(registry.get_service::<String>("config").unwrap().as_str(), "dev");

    // 3) Duplicate names are rejected.
    assert!(registry.register_service("config", config).is_err());
}
```

Key points:

- `get::<M>` returns `None` for a missing name **or** a type mismatch.
- `register_service` keys the `TypeId` of `T`, so `get_service::<T>` matches.
- Duplicate registrations fail with `Err(String)`.

## Example 3 — Grouping actors into a subsystem

A `Subsystem` owns its actors, spawns them, and exposes them through the registry.
The rest of the system talks to the subsystem only via the registry.

```rust
use async_trait::async_trait;
use spire_actor::{Actor, ActorSystem, ServiceRegistry, Subsystem};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

enum GreetMsg { Greet(String, oneshot::Sender<String>) }

struct Greeter;

#[async_trait]
impl Actor for Greeter {
    type Message = GreetMsg;
    async fn handle(&mut self, msg: GreetMsg) {
        if let GreetMsg::Greet(name, reply) = msg {
            let _ = reply.send(format!("Hello, {name}!"));
        }
    }
}

struct GreetingsSubsystem { actor_count: usize }

impl Subsystem for GreetingsSubsystem {
    type Handles = (mpsc::Sender<GreetMsg>, JoinHandle<()>);

    fn spawn(self, registry: &ServiceRegistry) -> Self::Handles {
        let (tx, rx) = mpsc::channel(32);
        let handle = Greeter.spawn(rx);
        registry.register("greeter", tx.clone()).unwrap();
        (tx, handle)
    }

    fn actor_count(&self) -> usize { self.actor_count }
}

#[tokio::main]
async fn main() {
    let system = ActorSystem::new();
    let _handles = GreetingsSubsystem { actor_count: 1 }.spawn(system.registry());

    // Other components reach the subsystem only through the registry.
    let tx: mpsc::Sender<GreetMsg> = system.registry().get("greeter").unwrap();

    let (reply_tx, reply_rx) = oneshot::channel();
    let _ = tx.send(GreetMsg::Greet("world".into(), reply_tx)).await;
    let reply = reply_rx.await.unwrap();
    assert_eq!(reply, "Hello, world!");
    println!("{reply}");
}
```

Key points:

- `Subsystem::spawn` receives `&ServiceRegistry` so it can register its actors'
  senders; the parent never holds direct references to the subsystem's internals.
- `Handles` can be anything — senders, join handles, or a custom struct.

## Example 4 — Child actor systems (lazy vs eager init)

A `ChildActor` presents one mailbox to the outside world but manages its own internal
`ActorSystem`. `init` runs once — lazily on the first message (`spawn_child`) or
immediately at spawn (`spawn_child_eager`).

```rust
use std::sync::Arc;
use async_trait::async_trait;
use spire_actor::{spawn_child, spawn_child_eager, Actor, ActorSystem,
                  ChildActor, ChildContext, ServiceRegistry};
use tokio::sync::{mpsc, oneshot};

enum StoreMsg { Set(i32), Get(oneshot::Sender<i32>) }

struct Store { value: i32 }

#[async_trait]
impl Actor for Store {
    type Message = StoreMsg;
    async fn handle(&mut self, msg: StoreMsg) {
        match msg {
            StoreMsg::Set(v) => self.value = v,
            StoreMsg::Get(reply) => { let _ = reply.send(self.value); }
        }
    }
}

enum ChildMsg { Set(i32), Get(oneshot::Sender<i32>) }

struct Child { store_tx: Option<mpsc::Sender<StoreMsg>> }

#[async_trait]
impl ChildActor for Child {
    type Message = ChildMsg;

    fn init(&mut self, ctx: &mut ChildContext) {
        self.store_tx = Some(ctx.spawn(Store { value: 0 }));
    }

    async fn handle(&mut self, _ctx: &ChildContext, msg: ChildMsg) {
        let tx = self.store_tx.as_ref().unwrap();
        match msg {
            ChildMsg::Set(v) => { let _ = tx.send(StoreMsg::Set(v)).await; }
            ChildMsg::Get(reply) => {
                let (reply_tx, reply_rx) = oneshot::channel();
                let _ = tx.send(StoreMsg::Get(reply_tx)).await;
                let _ = reply.send(reply_rx.await.unwrap_or(-1));
            }
        }
    }
}

#[tokio::main]
async fn main() {
    let system = ActorSystem::new();
    let registry = Arc::new(ServiceRegistry::new());

    // Lazy init: Child::init runs on the first message.
    let lazy = spawn_child(&system, registry.clone(), |_ctx| Child { store_tx: None });
    let (reply_tx, reply_rx) = oneshot::channel();
    let _ = lazy.send(ChildMsg::Set(42)).await;
    let _ = lazy.send(ChildMsg::Get(reply_tx)).await;
    assert_eq!(reply_rx.await.unwrap(), 42);

    // Eager init: Child::init runs now; misconfiguration fails at startup.
    let eager = spawn_child_eager(&system, registry, |_ctx| Child { store_tx: None });
    let (reply_tx, reply_rx) = oneshot::channel();
    let _ = eager.send(ChildMsg::Get(reply_tx)).await;
    assert_eq!(reply_rx.await.unwrap(), 0);
    println!("child system OK");
}
```

Key points:

- `init` receives `&mut ChildContext`; use it to spawn inner actors and cache parent
  services (`ctx.service`) in struct fields.
- Use `spawn_child_eager` when missing services should fail at startup.
- When the child wrapper's task ends, all inner actors are aborted via
  `ChildContext::drop`.



