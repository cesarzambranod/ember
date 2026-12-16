//! Ember: motor de caché y base de datos clave-valor en memoria, estilo Redis.
//!
//! La biblioteca expone cuatro módulos:
//!
//! - `protocol`: framing RESP incremental y encoders de respuesta.
//! - `error`: taxonomía `error::EmberError` y su mapeo a respuesta RESP.
//! - `store`: particionado en shards, expiración TTL y contadores atómicos.
//! - `commands`: enum de comandos, parsing de aridad/opciones y ejecución.
//!
//! Las decisiones de diseño están en el documento local `specs/design.md`.

#![forbid(unsafe_code)]

pub mod commands;
pub mod error;
pub mod protocol;
pub mod store;

pub use error::EmberError;
