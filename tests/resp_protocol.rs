//! Integracion del bucle de conexion sobre `tokio::io::duplex`.
//!
//! No se abren puertos reales (RNF-03.2): cada test levanta un par de duplex,
//! corre `handle_client` en su propia tarea y habla el protocolo desde el otro
//! extremo del socket.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::BytesMut;
use ember::store::EmberStore;
use ember::{handle_client, EmberError};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream};
use tokio_util::sync::CancellationToken;

/// Capacidad del duplex: holgada para que un lote de pipelining entre sin
/// bloquear al cliente.
const CAPACIDAD: usize = 64 * 1024;

/// Lado cliente de un test: escribe en el socket y acumula lo leido.
struct Cliente {
    stream: DuplexStream,
    buf: BytesMut,
}

/// Una conexion de prueba: el cliente, el token de apagado y la tarea que
/// atiende el socket.
struct Conexion {
    cliente: Cliente,
    token: CancellationToken,
    tarea: tokio::task::JoinHandle<Result<(), EmberError>>,
}

impl Conexion {
    /// Levanta una conexion con el store indicado.
    fn levantar(store: Arc<EmberStore>) -> Conexion {
        let (stream, servidor) = tokio::io::duplex(CAPACIDAD);
        let token = CancellationToken::new();
        let tarea = tokio::spawn(handle_client(servidor, store, token.clone()));
        Conexion {
            cliente: Cliente {
                stream,
                buf: BytesMut::new(),
            },
            token,
            tarea,
        }
    }

    /// Escribe bytes crudos en el socket.
    async fn escribir(&mut self, datos: &[u8]) {
        self.cliente.stream.write_all(datos).await.unwrap();
        self.cliente.stream.flush().await.unwrap();
    }

    /// Lee hasta acumular `esperado.len()` bytes y los devuelve.
    async fn leer(&mut self, esperado: &[u8]) -> Vec<u8> {
        while self.cliente.buf.len() < esperado.len() {
            let leidos = tokio::time::timeout(
                Duration::from_secs(2),
                self.cliente.stream.read_buf(&mut self.cliente.buf),
            )
            .await
            .expect("el servidor no respondio a tiempo")
            .unwrap();
            assert!(leidos > 0, "el servidor cerro la conexion antes de tiempo");
        }
        self.cliente.buf.split_to(esperado.len()).to_vec()
    }

    /// Lee hasta que el servidor cierra la conexion.
    async fn leer_hasta_eof(&mut self) -> Vec<u8> {
        loop {
            let leidos = tokio::time::timeout(
                Duration::from_secs(2),
                self.cliente.stream.read_buf(&mut self.cliente.buf),
            )
            .await
            .expect("el servidor no cerro la conexion")
            .unwrap();
            if leidos == 0 {
                break;
            }
        }
        self.cliente.buf.split().to_vec()
    }

    /// Espera a que termine la tarea del servidor, con un tope de tiempo.
    async fn esperar(&mut self) -> Result<(), EmberError> {
        tokio::time::timeout(Duration::from_secs(2), &mut self.tarea)
            .await
            .expect("la tarea del servidor no termino")
            .expect("la tarea del servidor entro en panic")
    }
}

/// Un socket que falla al leer: simula un error de I/O del cliente.
struct StreamRoto;

impl AsyncRead for StreamRoto {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Ready(Err(io::Error::new(io::ErrorKind::BrokenPipe, "pipe roto")))
    }
}

impl AsyncWrite for StreamRoto {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(0))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

// ------------------------------------------------------- T5.1 comando completo

#[tokio::test]
async fn responde_a_un_comando_completo() {
    let store = Arc::new(EmberStore::new(4));
    let mut conexion = Conexion::levantar(store);
    conexion.escribir(b"*1\r\n$4\r\nPING\r\n").await;
    assert_eq!(conexion.leer(b"+PONG\r\n").await, b"+PONG\r\n".to_vec());
    conexion.token.cancel();
    conexion.esperar().await.unwrap();
}

// ------------------------------------------------ T5.3 frame fragmentado

#[tokio::test]
async fn un_frame_fragmentado_no_tira_los_bytes_sobrantes() {
    let store = Arc::new(EmberStore::new(4));
    let mut conexion = Conexion::levantar(store);

    // Un comando completo y otro partido en dos escrituras.
    conexion
        .escribir(b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPI")
        .await;
    tokio::task::yield_now().await;
    conexion.escribir(b"NG\r\n").await;

    // Las dos respuestas llegan completas y en orden: los bytes del frame
    // incompleto no se perdieron (RF-01.2, RF-01.3).
    assert_eq!(conexion.leer(b"+PONG\r\n").await, b"+PONG\r\n".to_vec());
    assert_eq!(conexion.leer(b"+PONG\r\n").await, b"+PONG\r\n".to_vec());
    conexion.token.cancel();
    conexion.esperar().await.unwrap();
}

// ------------------------------------------------------ T5.4 pipelining

#[tokio::test]
async fn el_pipelining_devuelve_las_respuestas_en_orden() {
    let store = Arc::new(EmberStore::new(4));
    let mut conexion = Conexion::levantar(store);

    let comandos: [&[u8]; 4] = [
        b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\n1\r\n",
        b"*2\r\n$4\r\nINCR\r\n$1\r\nk\r\n",
        b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n",
        b"*2\r\n$3\r\nTTL\r\n$1\r\nk\r\n",
    ];
    let respuestas: [&[u8]; 4] = [b"+OK\r\n", b":2\r\n", b"$1\r\n2\r\n", b":-1\r\n"];

    // Tres lotes de cuatro comandos, escritos de una sola vez.
    let mut peticion = Vec::new();
    for _ in 0..3 {
        for comando in comandos {
            peticion.extend_from_slice(comando);
        }
    }
    conexion.escribir(&peticion).await;

    // Las 12 respuestas salen en el mismo orden que los comandos (RF-01.10).
    for _ in 0..3 {
        for respuesta in respuestas {
            assert_eq!(conexion.leer(respuesta).await, respuesta.to_vec());
        }
    }
    conexion.token.cancel();
    conexion.esperar().await.unwrap();
}

// ------------------------------------------------------- T5.5 errores

#[tokio::test]
async fn un_error_de_arity_no_cierra_la_conexion() {
    let store = Arc::new(EmberStore::new(4));
    let mut conexion = Conexion::levantar(store);

    // GET sin clave: error de aridad.
    conexion.escribir(b"*1\r\n$3\r\nGET\r\n").await;
    let esperado = b"-ERR wrong number of arguments for 'GET' command\r\n";
    assert_eq!(conexion.leer(esperado).await, esperado.to_vec());

    // La conexion sigue viva: el comando siguiente se responde (RF-01.6).
    conexion.escribir(b"*1\r\n$4\r\nPING\r\n").await;
    assert_eq!(conexion.leer(b"+PONG\r\n").await, b"+PONG\r\n".to_vec());

    conexion.token.cancel();
    conexion.esperar().await.unwrap();
}

#[tokio::test]
async fn un_error_de_protocolo_cierra_la_conexion() {
    let store = Arc::new(EmberStore::new(4));
    let mut conexion = Conexion::levantar(store);

    // Un comando inline no es un array RESP: es error de protocolo.
    conexion.escribir(b"+PING\r\n").await;

    let recibidos = conexion.leer_hasta_eof().await;
    assert!(
        recibidos.starts_with(b"-ERR protocol error:"),
        "respuesta inesperada: {recibidos:?}"
    );
    // La conexion se cerro de forma ordenada (RF-01.12).
    let salida = conexion.esperar().await;
    assert!(matches!(salida, Err(EmberError::Protocol(_))));
}

#[tokio::test]
async fn un_error_de_io_cierra_la_conexion_sin_panic() {
    let store = Arc::new(EmberStore::new(4));
    let token = CancellationToken::new();
    let resultado = handle_client(StreamRoto, store, token).await;
    // El error de I/O se propaga como error de Ember, nunca como panic (RNF-02.2).
    assert!(matches!(resultado, Err(EmberError::Io(_))));
}

// ------------------------------------------------------ T5.6 cancelacion

#[tokio::test]
async fn la_cancelacion_termina_la_tarea_con_un_cliente_ocioso() {
    let store = Arc::new(EmberStore::new(4));
    let mut conexion = Conexion::levantar(store);
    // El cliente no escribe nada: la cancelacion es la unica salida posible.
    conexion.token.cancel();
    conexion.esperar().await.unwrap();
}

// ------------------------------- T5.7 cancelacion durante un comando en curso

#[tokio::test]
async fn la_cancelacion_no_deja_una_respuesta_a_medias() {
    let store = Arc::new(EmberStore::new(4));
    let mut conexion = Conexion::levantar(store);

    // Un lote grande: la cancelacion puede caer mientras el servidor responde.
    let mut peticion = Vec::new();
    for _ in 0..200 {
        peticion.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
    }
    conexion.escribir(&peticion).await;
    conexion.token.cancel();

    // Lo que llego son respuestas completas: nunca un frame a medias
    // (RF-06.13, RF-06.16).
    let recibidos = conexion.leer_hasta_eof().await;
    assert_eq!(recibidos.len() % 7, 0, "respuesta a medias: {recibidos:?}");
    for trozo in recibidos.chunks(7) {
        assert_eq!(trozo, b"+PONG\r\n");
    }
    conexion.esperar().await.unwrap();
}
