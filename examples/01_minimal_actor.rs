// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 NatureSense

//! Minimal actor: spawn a counter, fire-and-forget an increment, then use a
//! `Responder` for a request/reply round trip.

use async_trait::async_trait;
use spire_actor::{Actor, ActorError, ActorSystem, Responder};
use tokio::sync::oneshot;

/// The messages our counter understands.
enum CounterMsg {
    Increment,
    Get(Responder<i32>),
}

struct Counter {
    value: i32,
}

#[async_trait]
impl Actor for Counter {
    type Message = CounterMsg;

    async fn handle(&mut self, msg: CounterMsg) {
        match msg {
            CounterMsg::Increment => self.value += 1,
            CounterMsg::Get(reply) => {
                // The caller awaits this reply through the one-shot channel.
                let _ = reply.send(Ok(self.value));
            }
        }
    }
}

#[tokio::main]
async fn main() {
    let system = ActorSystem::new();
    let (tx, _handle) = system.spawn(Counter { value: 0 });

    // Fire-and-forget: no reply expected.
    let _ = tx.send(CounterMsg::Increment).await;

    // Request/reply: carry a `Responder<i32>` inside the message.
    let (reply_tx, reply_rx) = oneshot::channel();
    let _ = tx.send(CounterMsg::Get(reply_tx)).await;

    // The actor answers with `Ok(i32)` (or `Err(ActorError)`).
    let reply: Result<i32, ActorError> = reply_rx.await.expect("actor alive");
    assert_eq!(reply.unwrap(), 1);
    println!("counter value: 1");
}
