// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 NatureSense

//! Generic actor runtime — message-passing concurrency for Rust services.
//!
//! The runtime is deliberately free of domain types: it provides the `Actor` /
//! `ChildActorSystem` traits, the `ServiceRegistry` (name + `TypeId`-keyed
//! `Arc<dyn Any>` senders/services), and the `ActorSystem` container.
//! `spire-core` (the generic AI-app platform) and `spire-code`
//! (coding/development apps) build on it; nothing here knows about knowledge
//! graphs, embeddings, LLMs, build systems, or any UI.
//!
//! An `ActorSystem` is a graph of actors. `ChildActorSystem` is the only
//! grouping construct: it builds one actor (a single mailbox) out of a set of
//! private inner actors, and is registered in the parent system like any other
//! actor.

pub mod actor;
pub mod child_system;
pub mod messages;
pub mod registry;
pub mod system;

pub use actor::Actor;
pub use child_system::{spawn_child_system, spawn_child_system_eager, ChildActorSystem, ChildSystemContext};
pub use messages::*;
pub use registry::{ServiceRegistry, SharedServiceRegistry};
pub use system::ActorSystem;
