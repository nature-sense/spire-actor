// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 NatureSense

//! Subsystem: a cohesive group of actors that share one domain. The rest of
//! the system reaches the subsystem only through the service registry.

use async_trait::async_trait;
use spire_actor::{Actor, ActorSystem, ServiceRegistry, Subsystem};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

// --- The actor -------------------------------------------------------------

enum GreetMsg {
    Greet(String, oneshot::Sender<String>),
}

struct Greeter;

#[async_trait]
impl Actor for Greeter {
    type Message = GreetMsg;

    async fn handle(&mut self, msg: GreetMsg) {
        match msg {
            GreetMsg::Greet(name, reply) => {
                let _ = reply.send(format!("Hello, {name}!"));
            }
        }
    }
}

// --- The subsystem: one domain, one group of actors -------------------------

struct GreetingsSubsystem {
    actor_count: usize,
}

impl Subsystem for GreetingsSubsystem {
    type Handles = (mpsc::Sender<GreetMsg>, JoinHandle<()>);

    fn spawn(self, registry: &ServiceRegistry) -> Self::Handles {
        // Spawn the actor and register its sender so other components can find
        // it by name (type-checked on lookup).
        let (tx, rx) = mpsc::channel(32);
        let handle = Greeter.spawn(rx);
        registry.register("greeter", tx.clone()).unwrap();
        (tx, handle)
    }

    fn actor_count(&self) -> usize {
        self.actor_count
    }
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
