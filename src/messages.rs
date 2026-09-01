// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 NatureSense

//! Shared actor message plumbing — a typed error type and a typed oneshot
//! responder used for request/reply across all actors.

use thiserror::Error;
use tokio::sync::oneshot;

/// A sender for responding to actor requests.
pub type Responder<T> = oneshot::Sender<Result<T, ActorError>>;

/// Typed errors for the actor system.
#[derive(Debug, Error)]
pub enum ActorError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("Channel closed")]
    ChannelClosed,

    #[error("Internal error: {0}")]
    Internal(String),

    #[error("Setup failed: {0}")]
    SetupFailed(String),

    #[error("Send error: {0}")]
    SendError(String),

    #[error("Receive error: {0}")]
    RecvError(String),
}
