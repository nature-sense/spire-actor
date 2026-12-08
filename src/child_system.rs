// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 NatureSense

//! Child actor systems — modular actors that wrap their own internal ActorSystem.
//!
//! A `ChildActorSystem` behaves like a regular top-level actor to the outside world
//! (it is spawned via `spawn_child_system` and exposes a single `mpsc::Sender`), but
//! internally it manages its own sub-actors. Each child system is built once
//! by `ChildActorSystem::init`, where it may:
//!
//! - spawn internal sub-actors via `ChildSystemContext::spawn`
//! - look up top-level services from the parent `ServiceRegistry` and cache
//!   the senders in its struct fields (cached at init, not per-message)

use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use async_trait::async_trait;

use crate::{Actor, ActorSystem, ServiceRegistry};

/// Context available to a child actor system for its entire lifetime.
///
/// Acquired once in `ChildActorSystem::init`. Services are looked up here and
/// cached in the child's struct fields to avoid registry contention on the
/// message path.
pub struct ChildSystemContext {
    /// Internal mini-actor-system for spawning child actors.
    pub system: ActorSystem,
    /// Join handles for spawned children, aborted when the wrapper drops.
    handles: Vec<JoinHandle<()>>,
    /// Read-only access to the parent's service registry.
    registry: Arc<ServiceRegistry>,
}

impl ChildSystemContext {
    /// Spawn an inner actor, returning its sender channel.
    pub fn spawn<A: Actor>(&mut self, actor: A) -> mpsc::Sender<A::Message> {
        let (tx, handle) = self.system.spawn(actor);
        self.handles.push(handle);
        tx
    }

    /// Look up a top-level service by name, type-checked.
    ///
    /// The resulting sender should be cached inside the child's fields during
    /// `init` — do not call this on the hot message path.
    pub fn service<M: 'static>(&self, name: &str) -> Option<mpsc::Sender<M>> {
        self.registry.get::<M>(name)
    }
}

impl Drop for ChildSystemContext {
    fn drop(&mut self) {
        // Abort all inner actor tasks. Dropping the handles detaches the
        // tasks' completion; abort() actively terminates them.
        for handle in &self.handles {
            handle.abort();
        }
    }
}

/// A modular actor that wraps its own internal actor system.
///
/// Implementors are constructed via a factory closure passed to
/// `spawn_child_system`, then `init` runs once to set up internal actors and
/// cache service senders. All subsequent messages arrive via `handle`.
#[async_trait]
pub trait ChildActorSystem: Send + 'static {
    type Message: Send + 'static;

    /// Build the internal actor system. Called exactly once, before the
    /// message loop starts. Use this to spawn child actors and cache
    /// top-level service senders from `ctx.service(...)`.
    fn init(&mut self, ctx: &mut ChildSystemContext);

    /// Handle a single message. Access spawned children via cached senders.
    async fn handle(&mut self, ctx: &ChildSystemContext, msg: Self::Message);
}

/// Adapter that lets a `ChildActorSystem` be spawned as a regular top-level `Actor`.
struct ChildSystemWrapper<C: ChildActorSystem> {
    child: C,
    ctx: ChildSystemContext,
    initialized: bool,
}

#[async_trait]
impl<C: ChildActorSystem> Actor for ChildSystemWrapper<C> {
    type Message = C::Message;

    async fn handle(&mut self, msg: Self::Message) {
        // Lazy one-time init on first message (avoids needing an async `init`).
        if !self.initialized {
            self.child.init(&mut self.ctx);
            self.initialized = true;
        }
        self.child.handle(&self.ctx, msg).await;
    }
}

/// Spawn a child actor system as a top-level actor.
///
/// Returns a sender that can be used to send `C::Message` to the child system.
/// The child's internal actors and top-level service lookups are set up on the
/// first message (or immediately if you prefer eager init — call
/// [`spawn_child_system_eager`] for that).
pub fn spawn_child_system<C: ChildActorSystem>(
    system: &ActorSystem,
    registry: Arc<ServiceRegistry>,
    factory: impl FnOnce(&mut ChildSystemContext) -> C,
) -> mpsc::Sender<C::Message> {
    let mut ctx = ChildSystemContext {
        system: ActorSystem::new(),
        handles: Vec::new(),
        registry,
    };
    let child = factory(&mut ctx);
    let wrapper = ChildSystemWrapper {
        child,
        ctx,
        initialized: false,
    };
    system.spawn(wrapper).0
}

/// Eager variant of [`spawn_child_system`]: calls `init` immediately so any missing
/// services fail at startup rather than on the first message.
pub fn spawn_child_system_eager<C: ChildActorSystem>(
    system: &ActorSystem,
    registry: Arc<ServiceRegistry>,
    factory: impl FnOnce(&mut ChildSystemContext) -> C,
) -> mpsc::Sender<C::Message> {
    let mut ctx = ChildSystemContext {
        system: ActorSystem::new(),
        handles: Vec::new(),
        registry,
    };
    let mut child = factory(&mut ctx);
    child.init(&mut ctx);
    let wrapper = ChildSystemWrapper {
        child,
        ctx,
        initialized: true,
    };
    system.spawn(wrapper).0
}

#[cfg(test)]
mod tests {
    use super::*;

    enum InnerMsg {
        SetVal(i32),
        GetVal(tokio::sync::oneshot::Sender<i32>),
    }

    struct InnerActor {
        val: i32,
    }

    #[async_trait]
    impl Actor for InnerActor {
        type Message = InnerMsg;

        async fn handle(&mut self, msg: Self::Message) {
            match msg {
                InnerMsg::SetVal(v) => self.val = v,
                InnerMsg::GetVal(reply_to) => {
                    let _ = reply_to.send(self.val);
                }
            }
        }
    }

    enum ChildMsg {
        Set(i32),
        Get(tokio::sync::oneshot::Sender<i32>),
    }

    struct TestChild {
        inner_tx: mpsc::Sender<InnerMsg>,
    }

    #[async_trait]
    impl ChildActorSystem for TestChild {
        type Message = ChildMsg;

        fn init(&mut self, ctx: &mut ChildSystemContext) {
            self.inner_tx = ctx.spawn(InnerActor { val: 0 });
        }

        async fn handle(&mut self, _ctx: &ChildSystemContext, msg: Self::Message) {
            match msg {
                ChildMsg::Set(v) => {
                    let _ = self.inner_tx.send(InnerMsg::SetVal(v)).await;
                }
                ChildMsg::Get(reply_to) => {
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    let _ = self.inner_tx.send(InnerMsg::GetVal(tx)).await;
                    let val = rx.await.unwrap_or(-1);
                    let _ = reply_to.send(val);
                }
            }
        }
    }

    #[tokio::test]
    async fn child_actor_routes_to_inner_actor() {
        let system = ActorSystem::new();
        let registry = Arc::new(ServiceRegistry::new());

        let tx = spawn_child_system_eager(&system, registry, |_ctx| TestChild {
            // Placeholder; `TestChild::init` replaces it with the real sender.
            inner_tx: mpsc::channel(1).0,
        });

        // Set then get
        let _ = tx.send(ChildMsg::Set(42)).await;
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        let _ = tx.send(ChildMsg::Get(reply_tx)).await;
        let val = reply_rx.await.unwrap();
        assert_eq!(val, 42);
    }

    enum CounterMsg {
        Get(tokio::sync::oneshot::Sender<i32>),
    }

    struct Counter {
        count: i32,
    }

    #[async_trait]
    impl Actor for Counter {
        type Message = CounterMsg;

        async fn handle(&mut self, msg: Self::Message) {
            match msg {
                CounterMsg::Get(reply_to) => {
                    let _ = reply_to.send(self.count);
                }
            }
        }
    }

    enum ProbeMsg {
        GetCount(tokio::sync::oneshot::Sender<i32>),
    }

    struct ServiceProbe {
        counter_tx: Option<mpsc::Sender<CounterMsg>>,
    }

    #[async_trait]
    impl ChildActorSystem for ServiceProbe {
        type Message = ProbeMsg;

        fn init(&mut self, ctx: &mut ChildSystemContext) {
            // Look up the top-level counter sender (type-checked by name).
            self.counter_tx = ctx.service("counter");
        }

        async fn handle(&mut self, _ctx: &ChildSystemContext, msg: Self::Message) {
            match msg {
                ProbeMsg::GetCount(reply_to) => {
                    let tx = self.counter_tx.as_ref().unwrap();
                    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
                    let _ = tx.send(CounterMsg::Get(reply_tx)).await;
                    let val = reply_rx.await.unwrap_or(-1);
                    let _ = reply_to.send(val);
                }
            }
        }
    }

    #[tokio::test]
    async fn child_looks_up_parent_service_in_init() {
        let system = ActorSystem::new();
        let registry = Arc::new(ServiceRegistry::new());

        // Top-level counter actor, registered as a named service.
        let (counter_tx, mut counter_rx) = mpsc::channel::<CounterMsg>(8);
        tokio::spawn(async move {
            let mut counter = Counter { count: 0 };
            while let Some(msg) = counter_rx.recv().await {
                counter.handle(msg).await;
            }
        });
        registry.register("counter", counter_tx).unwrap();

        // Lazy spawn: `init` (and thus the service lookup) runs on first message.
        let tx = spawn_child_system(&system, registry, |_ctx| ServiceProbe { counter_tx: None });

        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        let _ = tx.send(ProbeMsg::GetCount(reply_tx)).await;
        let val = reply_rx.await.unwrap();
        assert_eq!(val, 0);
    }
}
