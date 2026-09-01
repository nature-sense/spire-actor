---
title: spire-actor — API Reference
description: Complete public API reference for spire-actor — Actor, Responder, ActorError, ServiceRegistry, ActorSystem, Subsystem, ChildActor, ChildContext, spawn_child, spawn_child_eager.
tags: [spire-actor, api, reference]
---

# spire-actor — API Reference

Every public item is re-exported from the crate root:

```rust
pub use actor::Actor;
pub use child_system::{spawn_child, spawn_child_eager, ChildActor, ChildContext};
pub use messages::*;                                  // Responder<T>, ActorError
pub use registry::{ServiceRegistry, SharedServiceRegistry};
pub use subsystem::Subsystem;
pub use system::ActorSystem;
```

## `Actor` (module `actor`)

```rust
#[async_trait]
pub trait Actor: Send + 'static {
    type Message: Send + 'static;

    /// Handle a single message asynchronously.
    async fn handle(&mut self, msg: Self::Message);

    /// Spawn this actor on a Tokio task, draining `rx` until the channel closes.
    fn spawn(mut self, mut rx: mpsc::Receiver<Self::Message>) -> JoinHandle<()>
    where
        Self: Sized,
    { /* default: tokio::spawn + recv-loop */ }
}
```

- `Message`: the mailbox payload type; typically one enum per actor.
- `handle`: called sequentially — an actor never processes two messages concurrently.
- `spawn`: default implementation; override only for custom loop logic.

## `Responder<T>` and `ActorError` (module `messages`)

```rust
/// A sender for responding to actor requests.
pub type Responder<T> = oneshot::Sender<Result<T, ActorError>>;
```

A message carrying a `Responder<T>` lets the caller await a typed reply. If the caller
has dropped the receiver, `send` fails silently.

### `ActorError`

```rust
#[derive(Debug, thiserror::Error)]
pub enum ActorError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("Channel closed")]
    ChannelClosed,

    #[error("Internal error: {0}")]
    Internal(String),

    #[error("Setup failed: {0}")]
    SetupFailed(String),

    #[error("Send error: {0}")]
    SendError(String),

    #[error("Receive error: {0}")]
    RecvError(String),
}
```

`Io` and `Serialization` implement `From`, so `?` works inside handlers that return
`Result<_, ActorError>`.

## `ServiceRegistry` and `SharedServiceRegistry` (module `registry`)

```rust
#[derive(Default)]
pub struct ServiceRegistry { /* name-keyed senders + services */ }

impl ServiceRegistry {
    /// Create an empty registry.
    pub fn new() -> Self;

    /// Register a named sender. Err if the name is taken.
    pub fn register<M: Send + 'static>(
        &self, name: &str, sender: mpsc::Sender<M>,
    ) -> Result<(), String>;

    /// Look up a sender by name, type-checking the message type.
    pub fn get<M: 'static>(&self, name: &str) -> Option<mpsc::Sender<M>>;

    /// Register a named shared service (`Arc<T>`). Err if the name is taken.
    pub fn register_service<T: Any + Send + Sync + 'static>(
        &self, name: &str, service: Arc<T>,
    ) -> Result<(), String>;

    /// Look up a shared service by name, type-checking the service type.
    pub fn get_service<T: Any + Send + Sync + 'static>(
        &self, name: &str,
    ) -> Option<Arc<T>>;

    /// Number of registered senders and services.
    pub fn len(&self) -> usize;

    /// True when both the sender map and the service map are empty.
    pub fn is_empty(&self) -> bool;

    /// Sorted names of all registered senders and services.
    pub fn names(&self) -> Vec<String>;
}

/// Convenience alias so services can be shared by value.
pub type SharedServiceRegistry = Arc<ServiceRegistry>;
```

Semantics:

- `register` / `register_service` reject duplicate names with `Err(String)`.
- `get` / `get_service` return `None` when the name is missing **or** the stored type
  does not match the requested type (verified with `TypeId`).
- `register_service` keys the `TypeId` of `T` (not `Arc<T>`), so
  `register_service::<dyn Clock>` matches `get_service::<dyn Clock>`.
- `len`, `is_empty`, and `names` consider both the sender and the service maps.

## `ActorSystem` (module `system`)

```rust
pub struct ActorSystem { /* owns Arc<ServiceRegistry> */ }

impl ActorSystem {
    /// New system with an empty service registry.
    pub fn new() -> Self;

    /// New system sharing an existing registry.
    pub fn with_registry(registry: Arc<ServiceRegistry>) -> Self;

    /// Spawn an actor; returns its sender and a JoinHandle.
    /// The mailbox is a bounded channel of capacity 32.
    pub fn spawn<A: Actor>(&self, actor: A) -> (mpsc::Sender<A::Message>, JoinHandle<()>);

    /// Access the shared service registry.
    pub fn registry(&self) -> &Arc<ServiceRegistry>;

    /// Register a named sender on this system's registry.
    pub fn register<M: Send + 'static>(
        &self, name: &str, sender: mpsc::Sender<M>,
    ) -> Result<(), String>;
}

impl Default for ActorSystem { /* = new() */ }
```

## `Subsystem` (module `subsystem`)

```rust
pub trait Subsystem: Send + 'static {
    /// Values the subsystem exposes to the rest of the system after spawn.
    type Handles;

    /// Spawn all owned actors, register their senders in `registry`,
    /// and return `Handles` (senders, join handles, ...).
    fn spawn(self, registry: &ServiceRegistry) -> Self::Handles;

    /// Number of actors owned by this subsystem (for diagnostics).
    fn actor_count(&self) -> usize;
}
```

## `ChildActor`, `ChildContext`, `spawn_child`, `spawn_child_eager` (module `child_system`)

```rust
/// Context available to a child actor system for its entire lifetime.
pub struct ChildContext {
    /// Internal mini-actor-system for spawning inner actors.
    pub system: ActorSystem,
    /* join handles + parent registry are private */
}

impl ChildContext {
    /// Spawn an inner actor, returning its sender channel.
    pub fn spawn<A: Actor>(&mut self, actor: A) -> mpsc::Sender<A::Message>;

    /// Type-checked lookup of a top-level service by name.
    /// Cache the result in a field during `init` — not per message.
    pub fn service<M: 'static>(&self, name: &str) -> Option<mpsc::Sender<M>>;
}

impl Drop for ChildContext { /* aborts all inner actor tasks */ }

#[async_trait]
pub trait ChildActor: Send + 'static {
    type Message: Send + 'static;

    /// Build the internal actor system. Called exactly once.
    fn init(&mut self, ctx: &mut ChildContext);

    /// Handle one message; reach inner actors via cached senders.
    async fn handle(&mut self, ctx: &ChildContext, msg: Self::Message);
}

/// Spawn a child system as a top-level actor; `init` runs on the first message.
pub fn spawn_child<C: ChildActor>(
    system: &ActorSystem,
    registry: Arc<ServiceRegistry>,
    factory: impl FnOnce(&mut ChildContext) -> C,
) -> mpsc::Sender<C::Message>;

/// Eager variant: `init` runs immediately, so missing services fail at startup.
pub fn spawn_child_eager<C: ChildActor>(
    system: &ActorSystem,
    registry: Arc<ServiceRegistry>,
    factory: impl FnOnce(&mut ChildContext) -> C,
) -> mpsc::Sender<C::Message>;
```

Notes:

- The factory closure receives `&mut ChildContext` and must produce the child value;
  fields populated later by `init` may start as placeholders.
- `spawn_child` is lazy; `spawn_child_eager` fails fast on misconfiguration.
- When the child wrapper's task ends, `ChildContext::drop` aborts every inner actor.


