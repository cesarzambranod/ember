//! La conexion del cliente: una orden por vuelta.
//!
//! El framing no se reimplementa: el comando se arma con `encode_command` y
//! la respuesta se decodifica con `try_parse_response`, los dos de la
//! biblioteca (RF-08.7).

use bytes::{Bytes, BytesMut};
use ember::protocol::{encode_command, try_parse_response, RespValue};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Error del cliente: la conexion o el protocolo fallaron.
#[derive(Debug, thiserror::Error)]
pub enum CliError {
    /// No se pudo abrir la conexion.
    #[error("no se pudo conectar a {host}:{puerto}: {fuente}")]
    Conexion {
        /// Direccion del servidor.
        host: String,
        /// Puerto del servidor.
        puerto: u16,
        /// Error del sistema.
        fuente: std::io::Error,
    },
    /// Error de entrada y salida.
    #[error("error de E/S: {0}")]
    Io(#[from] std::io::Error),
    /// Respuesta malformada del servidor.
    #[error("respuesta invalida del servidor: {0}")]
    Protocolo(#[from] ember::EmberError),
}

/// Un cliente conectado a un servidor Ember.
#[derive(Debug)]
pub struct Cliente {
    /// El socket con el servidor.
    stream: TcpStream,
    /// Los bytes leidos que todavia no forman una respuesta completa.
    buffer: BytesMut,
}

impl Cliente {
    /// Abre la conexion con el servidor.
    pub async fn conectar(host: &str, puerto: u16) -> Result<Cliente, CliError> {
        let stream =
            TcpStream::connect((host, puerto))
                .await
                .map_err(|fuente| CliError::Conexion {
                    host: host.to_string(),
                    puerto,
                    fuente,
                })?;
        Ok(Cliente {
            stream,
            buffer: BytesMut::with_capacity(8 * 1024),
        })
    }

    /// Ejecuta una orden y devuelve el valor de la respuesta y el frame crudo.
    ///
    /// El frame crudo es lo que el servidor emitio, byte a byte: es lo que
    /// muestra el modo `--raw` (RF-08.4).
    pub async fn ejecutar(&mut self, args: &[String]) -> Result<(RespValue, Bytes), CliError> {
        let partes: Vec<&[u8]> = args.iter().map(|arg| arg.as_bytes()).collect();
        self.stream.write_all(&encode_command(&partes)).await?;
        self.stream.flush().await?;
        loop {
            if let Some((valor, frame)) = try_parse_response(&mut self.buffer)? {
                return Ok((valor, frame));
            }
            let leidos = self.stream.read_buf(&mut self.buffer).await?;
            if leidos == 0 {
                return Err(CliError::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "el servidor cerro la conexion",
                )));
            }
        }
    }
}
