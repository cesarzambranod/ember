//! Utilería compartida por los tests.
//!
//! - `ManualClock`: reloj controlable para que los tests de TTL sean
//!   deterministas y no dependan de `sleep` (RNF-03.1, D-3).
//! - `MapEnv`: fuente de variables de entorno en memoria, para probar la
//!   precedencia CLI > env > defaults sin tocar el entorno del proceso.
//! - `spawn_test_server`: servidor de Ember en un puerto efímero, con un
//!   `CancellationToken` explícito para probar el apagado (RNF-03.3).
//!
//! El módulo se incluye en los tests de integración con `mod support;` y en los
//! tests unitarios del crate con `#[path = "../tests/support/mod.rs"]`, de modo que
//! hay una sola implementación de la utilería de pruebas.

#![allow(dead_code)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use ember::config::{Config, EnvSource};
use ember::server::{self, ServerError};
use ember::store::Clock;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Fuente de variables de entorno en memoria.
///
/// Los tests no dependen del entorno del proceso: el que se prueba es el
/// mapa que se pasa (RF-06.1, RF-06.4).
#[derive(Debug, Clone, Default)]
pub struct MapEnv {
    variables: HashMap<String, String>,
}

impl MapEnv {
    /// Un entorno sin variables.
    pub fn new() -> Self {
        Self::default()
    }

    /// Agrega una variable y devuelve el entorno.
    pub fn with(mut self, clave: &str, valor: &str) -> Self {
        self.variables.insert(clave.to_string(), valor.to_string());
        self
    }
}

impl EnvSource for MapEnv {
    fn get(&self, key: &str) -> Option<String> {
        self.variables.get(key).cloned()
    }
}

/// Levanta un servidor de Ember en un puerto efímero.
///
/// Devuelve la dirección, el token de apagado y la tarea del servidor. El
/// token explícito permite probar el apagado sin la señal real (RNF-03.3).
pub async fn spawn_test_server(
    shards: usize,
) -> (
    SocketAddr,
    CancellationToken,
    JoinHandle<Result<(), ServerError>>,
) {
    let configuracion = Config {
        port: 0,
        shards,
        sweep_interval_ms: 100,
    };
    let token = CancellationToken::new();
    let servidor = server::bind(&configuracion, token.clone())
        .await
        .expect("no se pudo abrir el listener");
    let direccion = servidor.direccion();
    let tarea = tokio::spawn(servidor.serve(token.clone()));
    (direccion, token, tarea)
}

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
