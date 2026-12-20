//! Ciclo de vida del servidor: bind en loopback, conexiones y apagado ordenado.
//!
//! El servidor levanta tres cosas: el store compartido (RF-06.8), un sweeper
//! de expiración activa por shard (RF-06.10) y el listener en `127.0.0.1`
//! (RF-06.7). Cada conexión aceptada se atiende en su propia tarea (RF-06.9) y
//! todas se unen con un `JoinSet` cuando el proceso se apaga (RF-06.15).

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use thiserror::Error;
use tokio::net::TcpListener;
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;

use crate::config::Config;
use crate::handle_client;
use crate::store::EmberStore;

/// Tope de espera del apagado ordenado.
///
/// Las tareas que no terminan a tiempo se abandonan: el proceso debe salir
/// igual (RF-06.15).
const APAGADO_TIMEOUT: Duration = Duration::from_secs(5);

/// Error del ciclo de vida del servidor.
#[derive(Debug, Error)]
pub enum ServerError {
    /// No se pudo abrir el listener.
    #[error("no se pudo abrir el listener en {direccion}: {fuente}")]
    Bind {
        /// Dirección en la que se intentó escuchar.
        direccion: SocketAddr,
        /// Error original del sistema.
        #[source]
        fuente: io::Error,
    },
    /// Fallo al aceptar una conexión.
    #[error("error al aceptar una conexión: {0}")]
    Accept(#[source] io::Error),
}

/// Un servidor de Ember en marcha.
#[derive(Debug)]
pub struct Server {
    listener: TcpListener,
    store: Arc<EmberStore>,
    direccion: SocketAddr,
    sweepers: Vec<JoinHandle<()>>,
}

impl Server {
    /// La dirección donde escucha el servidor.
    pub fn direccion(&self) -> SocketAddr {
        self.direccion
    }

    /// Acepta conexiones hasta que el token se cancela.
    ///
    /// El bucle usa `select!` con `biased`: la cancelación gana el empate y
    /// el proceso no queda esperando conexiones (RF-06.14). Al cerrar, se espera
    /// a que terminen los clientes y los sweepers (RF-06.15).
    pub async fn serve(self, token: CancellationToken) -> Result<(), ServerError> {
        let Server {
            listener,
            store,
            direccion: _,
            sweepers,
        } = self;
        let mut tareas: JoinSet<()> = JoinSet::new();
        let mut error = None;

        loop {
            tokio::select! {
                biased;
                _ = token.cancelled() => break,
                aceptado = listener.accept() => {
                    match aceptado {
                        Ok((socket, _)) => {
                            let store = Arc::clone(&store);
                            let token = token.clone();
                            tareas.spawn(async move {
                                // El error de una conexión no tumba al servidor.
                                let _ = handle_client(socket, store, token).await;
                            });
                        }
                        Err(err) => {
                            // No hay forma de seguir aceptando: se apaga.
                            error = Some(ServerError::Accept(err));
                            token.cancel();
                            break;
                        }
                    }
                }
            }
        }

        // Apagado ordenado: se espera a que terminen los clientes (RF-06.14).
        let _ = tokio::time::timeout(APAGADO_TIMEOUT, tareas.join_all()).await;

        // Los sweepers terminan con el token (RF-06.10).
        for sweeper in sweepers {
            let _ = tokio::time::timeout(APAGADO_TIMEOUT, sweeper).await;
        }

        match error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

/// Levanta el servidor: store, sweepers y listener.
///
/// El listener se abre en la direccion configurada: `127.0.0.1` por default
/// (RF-06.7); `--bind` permite exponerlo, con la advertencia de L-7. El
/// puerto 0 de la configuración pide un puerto efímero al sistema (RNF-03.2).
pub async fn bind(config: &Config, token: CancellationToken) -> Result<Server, ServerError> {
    let store = Arc::new(EmberStore::new(config.shards));
    let sweepers = store.start_active_expiration(
        Duration::from_millis(config.sweep_interval_ms),
        token.clone(),
    );

    let direccion = SocketAddr::new(config.bind, config.port);
    let listener = TcpListener::bind(direccion)
        .await
        .map_err(|fuente| ServerError::Bind { direccion, fuente })?;
    let direccion = listener.local_addr().unwrap_or(direccion);

    Ok(Server {
        listener,
        store,
        direccion,
        sweepers,
    })
}
