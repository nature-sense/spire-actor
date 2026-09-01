// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 NatureSense

//! Service registry — named, type-checked access to top-level actor senders.
//!
//! Top-level actors register their `mpsc::Sender<Message>` under a string name.
//! Child actor systems and other late-bound components look services up by
//! name at init time and cache the sender directly in their struct fields.
//! This avoids Mutex contention on every message and fails fast if a required
//! service was never registered.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

/// A type-erased sender with its message TypeId so lookups are type-checked.
struct ErasedSender {
    /// Boxed `mpsc::Sender<M>` (Any-downcast on lookup).
    inner: Box<dyn Any + Send>,
    /// TypeId of the sender's message type.
    type_id: TypeId,
}

/// A type-erased shared service (e.g. `Arc<dyn TraitObject>`).
struct ErasedService {
    /// Arc-wrapped service (Any-downcast on lookup).
    inner: Arc<dyn Any + Send + Sync>,
    /// TypeId of the SERVICE type (`Arc<T>`'s inner `T`).
    type_id: TypeId,
}

/// Thread-safe registry of named actor senders AND shared services.
///
/// Lookup verifies the expected type via `TypeId`, so a caller asking
/// for `mpsc::Sender<ChatMessage>` cannot accidentally receive a sender for a
/// different message type, and `get_service::<dyn AnyService>` cannot receive a
/// service of a different type — lookups return `None` on mismatch.
#[derive(Default)]
pub struct ServiceRegistry {
    senders: Mutex<HashMap<String, ErasedSender>>,
    services: Mutex<HashMap<String, ErasedService>>,
}

impl ServiceRegistry {
    /// Create an empty registry.
    pub fn new() -> Self {
        Self {
            senders: Mutex::new(HashMap::new()),
            services: Mutex::new(HashMap::new()),
        }
    }

    /// Register a named sender. Returns `Err` if the name is already taken.
    pub fn register<M: Send + 'static>(
        &self,
        name: &str,
        sender: mpsc::Sender<M>,
    ) -> Result<(), String> {
        let mut map = self
            .senders
            .lock()
            .map_err(|e| format!("registry poisoned: {e}"))?;
        if map.contains_key(name) {
            return Err(format!("Service '{}' already registered", name));
        }
        map.insert(
            name.to_string(),
            ErasedSender {
                inner: Box::new(sender),
                type_id: TypeId::of::<mpsc::Sender<M>>(),
            },
        );
        Ok(())
    }

    /// Look up a sender by name, type-checking the message type.
    ///
    /// Returns `Some(sender)` only if the name exists AND the message type
    /// matches. Otherwise `None`.
    pub fn get<M: 'static>(&self, name: &str) -> Option<mpsc::Sender<M>> {
        let map = self.senders.lock().ok()?;
        let entry = map.get(name)?;
        if entry.type_id != TypeId::of::<mpsc::Sender<M>>() {
            return None;
        }
        entry.inner.downcast_ref::<mpsc::Sender<M>>().cloned()
    }

    /// Number of registered senders and services.
    pub fn len(&self) -> usize {
        let senders = self.senders.lock().map(|m| m.len()).unwrap_or(0);
        let services = self.services.lock().map(|m| m.len()).unwrap_or(0);
        senders + services
    }

    /// Register a named shared service (e.g. `Arc<dyn Embedder>`).
    ///
    /// Keyed by `TypeId::of::<T>()` where `T` is the service type, NOT the Arc
    /// wrapper — so `register_service::<dyn Embedder>(...)` matches
    /// `get_service::<dyn Embedder>(...)`. Returns `Err` if the name is taken.
    pub fn register_service<T: Any + Send + Sync + 'static>(
        &self,
        name: &str,
        service: Arc<T>,
    ) -> Result<(), String> {
        let mut map = self
            .services
            .lock()
            .map_err(|e| format!("registry poisoned: {e}"))?;
        if map.contains_key(name) {
            return Err(format!("Service '{}' already registered", name));
        }
        map.insert(
            name.to_string(),
            ErasedService {
                inner: service,
                type_id: TypeId::of::<T>(),
            },
        );
        Ok(())
    }

    /// Look up a shared service by name, type-checking the service type.
    /// Returns `Some(Arc<T>)` only when name exists AND the type matches.
    pub fn get_service<T: Any + Send + Sync + 'static>(&self, name: &str) -> Option<Arc<T>> {
        let map = self.services.lock().ok()?;
        let entry = map.get(name)?;
        if entry.type_id != TypeId::of::<T>() {
            return None;
        }
        entry.inner.clone().downcast::<T>().ok()
    }

    /// Whether the registry is empty (senders + services).
    pub fn is_empty(&self) -> bool {
        let empty_senders = self.senders.lock().map(|m| m.is_empty()).unwrap_or(true);
        let empty_services = self.services.lock().map(|m| m.is_empty()).unwrap_or(true);
        empty_senders && empty_services
    }

    /// Names of all registered senders AND services.
    pub fn names(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .senders
            .lock()
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default();
        names.extend(
            self.services
                .lock()
                .map(|m| m.keys().cloned().collect::<Vec<String>>())
                .unwrap_or_default(),
        );
        names.sort();
        names
    }
}

/// Convenience alias so services can be shared by value.
pub type SharedServiceRegistry = Arc<ServiceRegistry>;

#[cfg(test)]
mod tests {
    use super::*;

    /// Uninhabited message types — used only as `TypeId` markers to prove that
    /// sender lookups are type-checked.
    #[derive(Debug)]
    enum TestMsg {}

    #[derive(Debug)]
    enum OtherMsg {}

    #[test]
    fn register_and_get_round_trip() {
        let registry = ServiceRegistry::new();
        let (tx, _rx) = mpsc::channel::<TestMsg>(8);
        registry.register("test", tx.clone()).unwrap();
        let got: mpsc::Sender<TestMsg> = registry.get("test").unwrap();
        // Dropping the original sender leaves `got` as the only remaining.
        drop(tx);
        assert!(!got.is_closed());
    }

    #[test]
    fn type_mismatch_returns_none() {
        let registry = ServiceRegistry::new();
        let (tx, _rx) = mpsc::channel::<TestMsg>(8);
        registry.register("test", tx).unwrap();
        let wrong: Option<mpsc::Sender<OtherMsg>> = registry.get("test");
        assert!(wrong.is_none());
    }

    #[test]
    fn missing_name_returns_none() {
        let registry = ServiceRegistry::new();
        let missing: Option<mpsc::Sender<TestMsg>> = registry.get("nope");
        assert!(missing.is_none());
    }

    #[test]
    fn duplicate_name_rejected() {
        let registry = ServiceRegistry::new();
        let (tx1, _rx1) = mpsc::channel::<TestMsg>(8);
        let (tx2, _rx2) = mpsc::channel::<TestMsg>(8);
        registry.register("dup", tx1).unwrap();
        assert!(registry.register("dup", tx2).is_err());
    }

    #[test]
    fn service_register_and_get_round_trip() {
        let registry = ServiceRegistry::new();
        let svc: Arc<i32> = Arc::new(42);
        registry.register_service("num", svc).unwrap();
        let got: Option<Arc<i32>> = registry.get_service("num");
        assert_eq!(got.as_deref(), Some(&42));
    }

    #[test]
    fn service_type_mismatch_returns_none() {
        let registry = ServiceRegistry::new();
        let svc: Arc<i32> = Arc::new(42);
        registry.register_service("num", svc).unwrap();
        let wrong: Option<Arc<u64>> = registry.get_service("num");
        assert!(wrong.is_none());
    }

    #[test]
    fn service_missing_name_returns_none() {
        let registry = ServiceRegistry::new();
        let missing: Option<Arc<i32>> = registry.get_service("nope");
        assert!(missing.is_none());
    }

    #[test]
    fn service_duplicate_name_rejected() {
        let registry = ServiceRegistry::new();
        let first: Arc<i32> = Arc::new(1);
        let second: Arc<i32> = Arc::new(2);
        registry.register_service("dup", first).unwrap();
        assert!(registry.register_service("dup", second).is_err());
    }

    #[test]
    fn len_is_empty_and_names_cover_senders_and_services() {
        let registry = ServiceRegistry::new();
        assert_eq!(registry.len(), 0);
        assert!(registry.is_empty());

        let (tx, _rx) = mpsc::channel::<TestMsg>(8);
        registry.register("s1", tx).unwrap();
        assert_eq!(registry.len(), 1);
        assert!(!registry.is_empty());

        let svc: Arc<i32> = Arc::new(7);
        registry.register_service("svc1", svc).unwrap();
        assert_eq!(registry.len(), 2);
        assert!(!registry.is_empty());

        assert_eq!(registry.names(), vec!["s1".to_string(), "svc1".to_string()]);
    }
}
