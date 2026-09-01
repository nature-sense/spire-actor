// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 NatureSense

//! Subsystem trait — a cohesive group of actors that share a domain.
//!
//! Each subsystem owns the actors in its domain, spawns them on the
//! runtime, and registers their senders in the parent system's registry.
//! The coordinator only talks to subsystems through the registry — no
//! actor in one subsystem reaches into another subsystem's internals.

use crate::registry::ServiceRegistry;

/// A group of actors that make up one functional domain (e.g. project
/// lifecycle, build system, MCP integration, LLM/AI, tools).
pub trait Subsystem: Send + 'static {
    /// Values the subsystem exposes to the rest of the system after spawn.
    type Handles;

    /// Spawn all actors owned by this subsystem, register their senders
    /// in `registry`, and return a set of handles for coordinated shutdown
    /// or direct access from the parent.
    fn spawn(self, registry: &ServiceRegistry) -> Self::Handles;

    /// Number of actors owned by this subsystem (for diagnostics).
    fn actor_count(&self) -> usize;
}
