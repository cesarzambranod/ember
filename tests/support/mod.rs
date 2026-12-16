//! Utilería compartida por los tests.
//!
//! - `ManualClock`: reloj controlable para que los tests de TTL sean
//!   deterministas y no dependan de `sleep` (RNF-03.1, D-3).
//!
//! El módulo se incluye en los tests de integración con `mod support;` y en los
//! tests unitarios del crate con `#[path = "../tests/support/mod.rs"]`, de modo que
//! hay una sola implementación del reloj de pruebas.

#![allow(dead_code)]

use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use ember::store::Clock;

/// Reloj monotónico controlado manualmente por los tests.
///
/// Arranca en `Instant::now()` y avanza solo cuando el test lo pide con
/// `advance`.
#[derive(Debug)]
pub struct ManualClock {
    base: Instant,
    offset: Mutex<Duration>,
}

impl ManualClock {
    /// Crea un reloj en el instante actual.
    pub fn new() -> Self {
        Self {
            base: Instant::now(),
            offset: Mutex::new(Duration::ZERO),
        }
    }

    /// Adelanta el reloj en `delta`.
    pub fn advance(&self, delta: Duration) {
        let mut offset = self.offset.lock().unwrap_or_else(PoisonError::into_inner);
        *offset += delta;
    }
}

impl Default for ManualClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Instant {
        let offset = *self.offset.lock().unwrap_or_else(PoisonError::into_inner);
        self.base + offset
    }
}
