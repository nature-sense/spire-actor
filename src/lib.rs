// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 NatureSense

//! Generic actor runtime — message-passing concurrency for Rust services.
//!
//! The runtime is deliberately free of domain types: it provides the `Actor` /
//! `ChildActor` traits, the `ServiceRegistry` (name + `TypeId`-keyed
//! `Arc<dyn Any>` senders/services), the `Subsystem` grouping trait, and the
//! `ActorSystem` container. `spire-core` (the generic AI-app platform) and
//! `spire-code` (coding/development apps) build on it; nothing here knows
//! about knowledge graphs, embeddings, LLMs, build systems, or any UI.

pub mod actor;
pub mod child_system;
pub mod messages;
pub mod registry;
pub mod subsystem;
pub mod system;

pub use actor::Actor;
pub use child_system::{spawn_child, spawn_child_eager, ChildActor, ChildContext};
pub use messages::*;
pub use registry::{ServiceRegistry, SharedServiceRegistry};
pub use subsystem::Subsystem;
pub use system::ActorSystem;
