// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 NatureSense

//! Service registry: named, type-checked registration of actor senders and
//! shared (`Arc<T>`) services.

use std::sync::Arc;

use async_trait::async_trait;
use spire_actor::{Actor, ActorSystem, ServiceRegistry};
use tokio::sync::{mpsc, oneshot};

/// A tiny actor so we have a real sender to register.
enum TickMsg {
    Ping(oneshot::Sender<&'static str>),
}

struct Tick;

#[async_trait]
impl Actor for Tick {
    type Message = TickMsg;

    async fn handle(&mut self, msg: TickMsg) {
        match msg {
            TickMsg::Ping(reply) => {
                let _ = reply.send("pong");
            }
        }
    }
}

/// A message type that `Tick` does NOT accept — used to prove type-checked lookups.
enum WrongMsg {}

#[tokio::main]
async fn main() {
    // 1) Registering an actor sender as a named service.
    let system = ActorSystem::new();
    let (tx, _handle) = system.spawn(Tick);
    system.register("tick", tx).unwrap();

    let got: mpsc::Sender<TickMsg> = system.registry().get("tick").expect("tick");
    let (reply_tx, reply_rx) = oneshot::channel();
    let _ = got.send(TickMsg::Ping(reply_tx)).await;
    assert_eq!(reply_rx.await.unwrap(), "pong");

    // Asking for the wrong message type returns None instead of misbehaving.
    let wrong: Option<mpsc::Sender<WrongMsg>> = system.registry().get("tick");
    assert!(wrong.is_none());

    // 2) Registering a shared service (Arc<T>), keyed by T (not Arc<T>).
    let registry = ServiceRegistry::new();
    let config: Arc<String> = Arc::new("dev".to_string());
    registry.register_service("config", config.clone()).unwrap();
    let got: Arc<String> = registry.get_service("config").unwrap();
    assert_eq!(got.as_str(), "dev");

    // 3) Duplicate names are rejected.
    assert!(registry.register_service("config", config).is_err());

    println!("registry OK");
}
