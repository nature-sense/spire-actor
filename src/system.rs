// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 NatureSense

//! `ActorSystem` — spawns actors onto the ambient Tokio runtime and owns the
//! shared service registry.

use crate::{Actor, ServiceRegistry};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// Manages a collection of actors running on the ambient Tokio runtime.
///
/// Uses `tokio::spawn` to run actors on the current runtime.
pub struct ActorSystem {
    /// Named service registry shared with child actor systems.
    registry: Arc<ServiceRegistry>,
}

impl ActorSystem {
    /// Create a new actor system with an empty service registry.
    pub fn new() -> Self {
        Self::with_registry(Arc::new(ServiceRegistry::new()))
    }

    /// Create a new actor system sharing an existing service registry.
    pub fn with_registry(registry: Arc<ServiceRegistry>) -> Self {
        Self { registry }
    }

    /// Spawn an actor, returning a sender channel and join handle.
    ///
    /// The actor will process messages from the returned sender on a background
    /// Tokio task until the sender is dropped.
    pub fn spawn<A: Actor>(&self, actor: A) -> (mpsc::Sender<A::Message>, JoinHandle<()>) {
        let (tx, rx) = mpsc::channel::<A::Message>(32);
        let handle = actor.spawn(rx);
        (tx, handle)
    }

    /// Access the shared service registry.
    pub fn registry(&self) -> &Arc<ServiceRegistry> {
        &self.registry
    }

    /// Register a named sender as a service on this system's registry.
    pub fn register<M: Send + 'static>(
        &self,
        name: &str,
        sender: mpsc::Sender<M>,
    ) -> Result<(), String> {
        self.registry.register(name, sender)
    }
}

impl Default for ActorSystem {
    fn default() -> Self {
        Self::new()
    }
}
