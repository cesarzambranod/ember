//! Integracion del bucle de conexion sobre `tokio::io::duplex`.
//!
//! No se abren puertos reales (RNF-03.2): cada test levanta un par de duplex,
//! corre `handle_client` en su propia tarea y habla el protocolo desde el otro
//! extremo del socket.

mod support;

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use ember::store::EmberStore;
use ember::EmberError;
use support::{respuesta, TestServer};
use tokio::io::{AsyncRead, AsyncWrite};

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

/// Levanta un servidor de pruebas sobre duplex.
fn servidor() -> TestServer {
    TestServer::new(Arc::new(EmberStore::new(4)))
}

// ------------------------------------------------------- T5.1 comando completo

#[tokio::test]
async fn responde_a_un_comando_completo() {
    let mut servidor = servidor();
    assert_eq!(servidor.ejecutar(&["PING"]).await, b"+PONG\r\n".to_vec());
    servidor.cancelar();
    servidor.esperar().await.unwrap();
}

// ------------------------------------------------ T5.3 frame fragmentado

#[tokio::test]
async fn un_frame_fragmentado_no_tira_los_bytes_sobrantes() {
    let mut servidor = servidor();

    // Un comando completo y otro partido en dos escrituras.
    servidor
        .escribir(b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPI")
        .await;
    tokio::task::yield_now().await;
    servidor.escribir(b"NG\r\n").await;

    // Las dos respuestas llegan completas y en orden: los bytes del frame
    // incompleto no se perdieron (RF-01.2, RF-01.3).
    assert_eq!(servidor.leer(b"+PONG\r\n").await, b"+PONG\r\n".to_vec());
    assert_eq!(servidor.leer(b"+PONG\r\n").await, b"+PONG\r\n".to_vec());
    servidor.cancelar();
    servidor.esperar().await.unwrap();
}

#[tokio::test]
async fn un_frame_escrito_byte_a_byte_produce_una_sola_respuesta() {
    let mut servidor = servidor();

    // El frame completo llega de a un byte: el parser debe acumularlo entero.
    for byte in support::comando_frame(&["PING"]) {
        servidor.escribir(&[byte]).await;
        tokio::task::yield_now().await;
    }

    assert_eq!(servidor.leer(b"+PONG\r\n").await, b"+PONG\r\n".to_vec());

    // Y no llega una segunda respuesta.
    let extra = tokio::time::timeout(Duration::from_millis(100), servidor.leer_hasta_eof()).await;
    assert!(
        extra.is_err(),
        "no debería haber una segunda respuesta: {extra:?}"
    );
    servidor.cancelar();
    servidor.esperar().await.unwrap();
}

// ------------------------------------------------------ T5.4 pipelining

#[tokio::test]
async fn el_pipelining_devuelve_las_respuestas_en_orden() {
    let mut servidor = servidor();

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
    servidor.escribir(&peticion).await;

    // Las 12 respuestas salen en el mismo orden que los comandos (RF-01.10).
    for _ in 0..3 {
        for respuesta in respuestas {
            assert_eq!(servidor.leer(respuesta).await, respuesta.to_vec());
        }
    }
    servidor.cancelar();
    servidor.esperar().await.unwrap();
}

// ------------------------------------------------------- T5.5 errores

#[tokio::test]
async fn un_error_de_arity_no_cierra_la_conexion() {
    let mut servidor = servidor();

    // GET sin clave: error de aridad.
    servidor.escribir(b"*1\r\n$3\r\nGET\r\n").await;
    let esperado = b"-ERR wrong number of arguments for 'GET' command\r\n";
    assert_eq!(servidor.leer(esperado).await, esperado.to_vec());

    // La conexion sigue viva: el comando siguiente se responde (RF-01.6).
    assert_eq!(servidor.ejecutar(&["PING"]).await, b"+PONG\r\n".to_vec());

    servidor.cancelar();
    servidor.esperar().await.unwrap();
}

#[tokio::test]
async fn un_array_vacio_produce_error_de_arity() {
    let mut servidor = servidor();

    // Un array sin elementos no es un PING: es un error de aridad (RF-01.7).
    servidor.escribir(b"*0\r\n").await;
    let esperado = b"-ERR wrong number of arguments for '' command\r\n";
    assert_eq!(servidor.leer(esperado).await, esperado.to_vec());

    // La conexion sigue viva.
    assert_eq!(servidor.ejecutar(&["PING"]).await, b"+PONG\r\n".to_vec());

    servidor.cancelar();
    servidor.esperar().await.unwrap();
}

#[tokio::test]
async fn un_comando_desconocido_no_cierra_la_conexion() {
    let mut servidor = servidor();

    let respuesta = servidor.ejecutar(&["FOO", "k"]).await;
    assert_eq!(respuesta, b"-ERR unknown command 'FOO'\r\n".to_vec());

    // La conexion sigue viva (RF-02.21).
    assert_eq!(servidor.ejecutar(&["PING"]).await, b"+PONG\r\n".to_vec());

    servidor.cancelar();
    servidor.esperar().await.unwrap();
}

#[tokio::test]
async fn una_longitud_invalida_produce_error_de_protocolo() {
    let mut servidor = servidor();

    // La longitud del array no es numerica (RF-01.4).
    servidor.escribir(b"*abc\r\n").await;
    let recibidos = servidor.leer_hasta_eof().await;
    assert!(
        recibidos.starts_with(b"-ERR protocol error:"),
        "respuesta inesperada: {recibidos:?}"
    );
    // El error de protocolo cierra la conexion (RF-01.12).
    assert!(matches!(
        servidor.esperar().await,
        Err(EmberError::Protocol(_))
    ));
}

#[tokio::test]
async fn un_bulk_sin_terminador_produce_error_de_protocolo() {
    let mut servidor = servidor();

    // El bulk declara 4 bytes pero el payload no termina en CRLF: la longitud
    // declarada no coincide con la real (RF-01.4).
    servidor.escribir(b"*1\r\n$4\r\nPINGXX").await;
    let recibidos = servidor.leer_hasta_eof().await;
    assert!(
        recibidos.starts_with(b"-ERR protocol error:"),
        "respuesta inesperada: {recibidos:?}"
    );
    assert!(matches!(
        servidor.esperar().await,
        Err(EmberError::Protocol(_))
    ));
}

#[tokio::test]
async fn un_error_de_protocolo_cierra_la_conexion() {
    let mut servidor = servidor();

    // Un array RESP malformado sigue siendo un error de protocolo: el
    // prefijo desconocido ya no lo es, porque es una orden inline (RF-01.4).
    servidor.escribir(b"*1\r\n$abc\r\n").await;

    let recibidos = servidor.leer_hasta_eof().await;
    assert!(
        recibidos.starts_with(b"-ERR protocol error:"),
        "respuesta inesperada: {recibidos:?}"
    );
    // La conexion se cerro de forma ordenada (RF-01.12).
    assert!(matches!(
        servidor.esperar().await,
        Err(EmberError::Protocol(_))
    ));
}

#[tokio::test]
async fn una_orden_inline_produce_la_misma_respuesta_que_el_array() {
    let mut servidor = servidor();

    // Una linea de texto plano es una orden (RF-01.13).
    servidor.escribir(b"PING\r\n").await;
    let recibidos = servidor.leer(&respuesta("+PONG~")).await;
    assert_eq!(recibidos, respuesta("+PONG~"));
}

#[tokio::test]
async fn una_linea_inline_en_blanco_no_produce_respuesta() {
    let mut servidor = servidor();

    // La linea en blanco se ignora: la unica respuesta es la del PING (RF-01.15).
    servidor.escribir(b"\r\nPING\r\n").await;
    let recibidos = servidor.leer(&respuesta("+PONG~")).await;
    assert_eq!(recibidos, respuesta("+PONG~"));
}

#[tokio::test]
async fn un_error_de_io_cierra_la_conexion_sin_panic() {
    let store = Arc::new(EmberStore::new(4));
    let token = tokio_util::sync::CancellationToken::new();
    let credencial = Arc::new(ember::auth::Credencial::new(None));
    let resultado = ember::handle_client(StreamRoto, store, credencial, token).await;
    // El error de I/O se propaga como error de Ember, nunca como panic (RNF-02.2).
    assert!(matches!(resultado, Err(EmberError::Io(_))));
}

// ------------------------------------------------------ T5.6 cancelacion

#[tokio::test]
async fn la_cancelacion_termina_la_tarea_con_un_cliente_ocioso() {
    let mut servidor = servidor();
    // El cliente no escribe nada: la cancelacion es la unica salida posible.
    servidor.cancelar();
    servidor.esperar().await.unwrap();
}

// ------------------------------- T5.7 cancelacion durante un comando en curso

#[tokio::test]
async fn la_cancelacion_no_deja_una_respuesta_a_medias() {
    let mut servidor = servidor();

    // Un lote grande: la cancelacion puede caer mientras el servidor responde.
    let mut peticion = Vec::new();
    for _ in 0..200 {
        peticion.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
    }
    servidor.escribir(&peticion).await;
    servidor.cancelar();

    // Lo que llego son respuestas completas: nunca un frame a medias
    // (RF-06.13, RF-06.16).
    let recibidos = servidor.leer_hasta_eof().await;
    assert_eq!(recibidos.len() % 7, 0, "respuesta a medias: {recibidos:?}");
    for trozo in recibidos.chunks(7) {
        assert_eq!(trozo, b"+PONG\r\n");
    }
    servidor.esperar().await.unwrap();
}
