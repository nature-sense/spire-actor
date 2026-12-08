// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 NatureSense

//! Child actor systems: one mailbox to the outside world, an internal
//! actor-system with inner actors inside. Demonstrates both lazy
//! (`spawn_child_system`) and eager (`spawn_child_system_eager`) initialization.

use std::sync::Arc;

use async_trait::async_trait;
use spire_actor::{
    spawn_child_system, spawn_child_system_eager, Actor, ActorSystem, ChildActorSystem, ChildSystemContext, ServiceRegistry,
};
use tokio::sync::{mpsc, oneshot};

// --- Inner actor owned by the child system ---------------------------------

enum StoreMsg {
    Set(i32),
    Get(oneshot::Sender<i32>),
}

struct Store {
    value: i32,
}

#[async_trait]
impl Actor for Store {
    type Message = StoreMsg;

    async fn handle(&mut self, msg: StoreMsg) {
        match msg {
            StoreMsg::Set(v) => self.value = v,
            StoreMsg::Get(reply) => {
                let _ = reply.send(self.value);
            }
        }
    }
}

// --- Child actor system: one mailbox outside, a Store inside ----------------

enum ChildMsg {
    Set(i32),
    Get(oneshot::Sender<i32>),
}

struct Child {
    store_tx: Option<mpsc::Sender<StoreMsg>>,
}

#[async_trait]
impl ChildActorSystem for Child {
    type Message = ChildMsg;

    // Runs exactly once: spawn inner actors and cache service senders.
    fn init(&mut self, ctx: &mut ChildSystemContext) {
        self.store_tx = Some(ctx.spawn(Store { value: 0 }));
    }

    async fn handle(&mut self, _ctx: &ChildSystemContext, msg: ChildMsg) {
        let tx = self.store_tx.as_ref().unwrap();
        match msg {
            ChildMsg::Set(v) => {
                let _ = tx.send(StoreMsg::Set(v)).await;
            }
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

    // Lazy init: `Child::init` runs on the first message.
    let lazy = spawn_child_system(&system, registry.clone(), |_ctx| Child { store_tx: None });

    let (reply_tx, reply_rx) = oneshot::channel();
    let _ = lazy.send(ChildMsg::Set(42)).await;
    let _ = lazy.send(ChildMsg::Get(reply_tx)).await;
    assert_eq!(reply_rx.await.unwrap(), 42);

    // Eager init: `Child::init` runs now, so misconfiguration fails at startup.
    let eager = spawn_child_system_eager(&system, registry, |_ctx| Child { store_tx: None });

    let (reply_tx, reply_rx) = oneshot::channel();
    let _ = eager.send(ChildMsg::Get(reply_tx)).await;
    assert_eq!(reply_rx.await.unwrap(), 0);
    println!("child system OK");
}
