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

// Permite que `tests/support/` use las rutas `ember::...` tanto en los tests de
// integracion como en los tests unitarios del crate, donde ese modulo se incluye
// con `#[path = "../tests/support/mod.rs"]`.
extern crate self as ember;

pub mod commands;
pub mod error;
pub mod protocol;
pub mod store;

pub use error::EmberError;

/// Utileria compartida por los tests unitarios del crate.
///
/// El modulo vive en `tests/support/mod.rs` porque los tests de integracion
/// lo incluyen con `mod support;`. Aqui se incluye **una sola vez** por crate
/// de compilacion: los tests unitarios de `store` y de `commands` lo usan
/// desde aca, y no cada uno por su cuenta.
#[cfg(test)]
#[path = "../tests/support/mod.rs"]
pub mod support;
