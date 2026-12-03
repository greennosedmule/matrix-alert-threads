//! matrix-alert-threads: Alertmanager notifications as Matrix threads, one
//! thread per alert-group episode.

pub mod config;
pub mod episodes;
pub mod matrix;
pub mod render;
pub mod store;
pub mod webhook;
