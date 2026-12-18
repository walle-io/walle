//! walle's management API: the `api` config section, the listener, problem+json errors and the
//! OpenAPI document (`openapi.json` at the repo root).
//!
//! The binary builds an [`state::ApiState`] and serves it with [`server::serve`] (the app is [`app::router`]); this crate never
//! depends on the binary.

pub mod app;
pub mod audit;
pub mod auth;
pub mod authz;
pub mod catalog;
pub mod cluster;
pub mod config;
pub mod context;
pub mod devloop;
pub mod dto;
pub mod error;
pub mod guard;
pub mod limit;
pub mod oidc;
pub mod openapi;
pub mod ops;
pub mod routes;
pub mod server;
pub mod session;
pub mod state;
pub mod status;
pub mod tail;
pub mod trace;
