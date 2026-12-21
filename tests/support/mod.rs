//! Utilería compartida por los tests.
//!
//! - `ManualClock`: reloj controlable para que los tests de TTL sean
//!   deterministas y no dependan de `sleep` (RNF-03.1, D-3).
//! - `MapEnv`: fuente de variables de entorno en memoria, para probar la
//!   precedencia CLI > env > defaults sin tocar el entorno del proceso.
//! - `TestServer`: servidor de pruebas sobre `tokio::io::duplex`, con el
//!   cliente de un lado y `handle_client` del otro.
//! - `spawn_test_listener`: servidor real en un puerto efímero, con un
//!   `CancellationToken` explícito para probar el apagado (RNF-03.3).
//!
//! El módulo se incluye en los tests de integración con `mod support;` y en los
//! tests unitarios del crate con `#[path = "../tests/support/mod.rs"]`, de modo que
//! hay una sola implementación de la utilería de pruebas.

#![allow(dead_code)]

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use ember::auth::Credencial;
use ember::config::{Config, EnvSource, DEFAULT_BIND};
use ember::server::{self, ServerError};
use ember::store::{Clock, EmberStore};
use ember::{handle_client, EmberError};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Espera acotada de las esperas de red de los tests.
pub const TIMEOUT: Duration = Duration::from_secs(5);

/// Base del tiempo Unix del reloj manual: 2023-11-14T22:13:20Z.
///
/// Los tests del TTL absoluto calculan sus instantes a partir de esta base,
/// para que sean deterministas (design.md § 4.6).
pub const UNIX_BASE_MS: i64 = 1_700_000_000_000;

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

/// Construye un frame RESP de comando a partir de sus argumentos.
///
/// ``*<n>\r\n`<len>\r\n<arg>\r\n...` es exactamente lo que escribe un cliente.
pub fn comando_frame(argumentos: &[&str]) -> Vec<u8> {
    let mut frame = Vec::new();
    frame.extend_from_slice(format!("*{}\r\n", argumentos.len()).as_bytes());
    for argumento in argumentos {
        frame.extend_from_slice(format!("${}\r\n{}\r\n", argumento.len(), argumento).as_bytes());
    }
    frame
}

/// Construye un frame RESP esperado a partir de una plantilla.
///
/// Cada `~` de la plantilla es un CRLF: las expectativas se leen igual que
/// las ve el cliente y sin escapes.
pub fn respuesta(plantilla: &str) -> Vec<u8> {
    let mut frame = Vec::new();
    for byte in plantilla.bytes() {
        if byte == b'~' {
            frame.extend_from_slice(&[13, 10]);
        } else {
            frame.push(byte);
        }
    }
    frame
}

/// Un servidor de pruebas sobre `tokio::io::duplex`.
///
/// De un lado está el cliente que habla RESP; del otro, `handle_client`
/// atendiendo el store. No se abren puertos reales (RNF-03.2).
#[derive(Debug)]
pub struct TestServer {
    stream: DuplexStream,
    buf: BytesMut,
    token: CancellationToken,
    tarea: JoinHandle<Result<(), EmberError>>,
    store: Arc<EmberStore>,
}

impl TestServer {
    /// Levanta el servidor de pruebas con el store indicado.
    pub fn new(store: Arc<EmberStore>) -> TestServer {
        TestServer::con_credencial(store, Credencial::new(None))
    }

    /// Levanta el servidor de pruebas con una contrasena.
    pub fn con_contrasena(store: Arc<EmberStore>, contrasena: &str) -> TestServer {
        TestServer::con_credencial(store, Credencial::new(Some(contrasena.to_string())))
    }

    /// Levanta el servidor de pruebas con la credencial indicada.
    pub fn con_credencial(store: Arc<EmberStore>, credencial: Credencial) -> TestServer {
        let (cliente, servidor) = tokio::io::duplex(64 * 1024);
        let token = CancellationToken::new();
        let tarea = tokio::spawn(handle_client(
            servidor,
            Arc::clone(&store),
            Arc::new(credencial),
            token.clone(),
        ));
        TestServer {
            stream: cliente,
            buf: BytesMut::new(),
            token,
            tarea,
            store,
        }
    }

    /// El store que atiende el servidor.
    pub fn store(&self) -> &Arc<EmberStore> {
        &self.store
    }

    /// Escribe bytes crudos en el socket.
    pub async fn escribir(&mut self, datos: &[u8]) {
        self.stream.write_all(datos).await.unwrap();
        self.stream.flush().await.unwrap();
    }

    /// Lee hasta acumular `esperado.len()` bytes y los devuelve.
    pub async fn leer(&mut self, esperado: &[u8]) -> Vec<u8> {
        while self.buf.len() < esperado.len() {
            let leidos = tokio::time::timeout(TIMEOUT, self.stream.read_buf(&mut self.buf))
                .await
                .expect("el servidor no respondió a tiempo")
                .unwrap();
            assert!(leidos > 0, "el servidor cerró la conexión antes de tiempo");
        }
        self.buf.split_to(esperado.len()).to_vec()
    }

    /// Lee hasta que el servidor cierra la conexión.
    pub async fn leer_hasta_eof(&mut self) -> Vec<u8> {
        loop {
            let leidos = tokio::time::timeout(TIMEOUT, self.stream.read_buf(&mut self.buf))
                .await
                .expect("el servidor no cerró la conexión")
                .unwrap();
            if leidos == 0 {
                break;
            }
        }
        self.buf.split().to_vec()
    }

    /// Envía un comando y devuelve el frame de respuesta.
    ///
    /// El frame se lee completo según su propio prefijo RESP, así el test no
    /// necesita saber de antemano cuánto mide la respuesta.
    pub async fn ejecutar(&mut self, argumentos: &[&str]) -> Vec<u8> {
        let frame = comando_frame(argumentos);
        self.escribir(&frame).await;
        self.leer_frame().await
    }

    /// Lee un frame RESP completo del socket.
    pub async fn leer_frame(&mut self) -> Vec<u8> {
        loop {
            if let Some(fin) = self.fin_de_frame() {
                return self.buf.split_to(fin).to_vec();
            }
            let leidos = tokio::time::timeout(TIMEOUT, self.stream.read_buf(&mut self.buf))
                .await
                .expect("el servidor no respondió a tiempo")
                .unwrap();
            assert!(leidos > 0, "el servidor cerró la conexión antes de tiempo");
        }
    }

    /// La posición del fin del primer frame completo del buffer, si la hay.
    fn fin_de_frame(&self) -> Option<usize> {
        fin_de_frame(&self.buf[..])
    }

    /// Cancela el servidor.
    pub fn cancelar(&self) {
        self.token.cancel();
    }

    /// Espera a que termine la tarea del servidor, con un tope de tiempo.
    pub async fn esperar(&mut self) -> Result<(), EmberError> {
        tokio::time::timeout(TIMEOUT, &mut self.tarea)
            .await
            .expect("la tarea del servidor no terminó")
            .expect("la tarea del servidor entró en panic")
    }
}

/// Los dos bytes del fin de linea del protocolo RESP: CR LF.
const CRLF: [u8; 2] = [13, 10];

/// La posicion del fin del primer frame RESP completo del buffer, si la hay.
///
/// Reconoce los seis tipos de respuesta: simple string, error, integer, bulk
/// string, bulk nil y array (que puede contener los anteriores).
pub fn fin_de_frame(buf: &[u8]) -> Option<usize> {
    if buf.is_empty() {
        return None;
    }
    match buf[0] {
        b'+' | b'-' | b':' => buf
            .windows(2)
            .position(|par| par == CRLF.as_slice())
            .map(|pos| pos + 2),
        b'$' => {
            let fin_cabecera = buf.windows(2).position(|par| par == CRLF.as_slice())?;
            let largo: i64 = std::str::from_utf8(&buf[1..fin_cabecera])
                .ok()?
                .parse()
                .ok()?;
            if largo < 0 {
                return Some(fin_cabecera + 2);
            }
            let largo = usize::try_from(largo).ok()?;
            let fin = fin_cabecera + 2 + largo + 2;
            if buf.len() >= fin {
                Some(fin)
            } else {
                None
            }
        }
        b'*' => {
            let fin_cabecera = buf.windows(2).position(|par| par == CRLF.as_slice())?;
            let largo: i64 = std::str::from_utf8(&buf[1..fin_cabecera])
                .ok()?
                .parse()
                .ok()?;
            if largo < 0 {
                return Some(fin_cabecera + 2);
            }
            let largo = usize::try_from(largo).ok()?;
            let mut posicion = fin_cabecera + 2;
            for _ in 0..largo {
                let fin = fin_de_frame(&buf[posicion..])?;
                posicion += fin;
            }
            Some(posicion)
        }
        _ => None,
    }
}

/// Levanta un servidor real de Ember en un puerto efímero.
///
/// Devuelve la dirección, el token de apagado y la tarea del servidor. El
/// token explícito permite probar el apagado sin la señal real (RNF-03.3).
pub async fn spawn_test_listener(
    shards: usize,
) -> (
    SocketAddr,
    CancellationToken,
    JoinHandle<Result<(), ServerError>>,
) {
    spawn_test_listener_en(DEFAULT_BIND, shards).await
}

/// Levanta un servidor real de Ember en un puerto efímero, escuchando en la
/// direccion indicada.
///
/// Permite comprobar que la direccion de escucha es la configurada (RF-06.7).
pub async fn spawn_test_listener_en(
    bind: IpAddr,
    shards: usize,
) -> (
    SocketAddr,
    CancellationToken,
    JoinHandle<Result<(), ServerError>>,
) {
    spawn_test_listener_con_config(bind, shards, None).await
}

/// Levanta un servidor real de Ember que exige una contrasena.
///
/// El servidor exige autenticacion: una conexion sin autenticar recibe
/// `-NOAUTH` (RF-06.22).
pub async fn spawn_test_listener_con_contrasena(
    shards: usize,
    contrasena: &str,
) -> (
    SocketAddr,
    CancellationToken,
    JoinHandle<Result<(), ServerError>>,
) {
    spawn_test_listener_con_config(DEFAULT_BIND, shards, Some(contrasena.to_string())).await
}

/// Levanta un servidor real de Ember con la configuracion indicada.
async fn spawn_test_listener_con_config(
    bind: IpAddr,
    shards: usize,
    requirepass: Option<String>,
) -> (
    SocketAddr,
    CancellationToken,
    JoinHandle<Result<(), ServerError>>,
) {
    let configuracion = Config {
        bind,
        port: 0,
        shards,
        sweep_interval_ms: 100,
        requirepass,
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

    /// El tiempo Unix avanza en lockstep con el instant.
    ///
    /// Sin esto, los tests del TTL absoluto (que habla en instantes Unix)
    /// se contradirian con el reloj monotono del store (design.md § 4.6).
    fn unix_now_ms(&self) -> i64 {
        let offset = *self.offset.lock().unwrap_or_else(PoisonError::into_inner);
        UNIX_BASE_MS.saturating_add(i64::try_from(offset.as_millis()).unwrap_or(i64::MAX))
    }
}
