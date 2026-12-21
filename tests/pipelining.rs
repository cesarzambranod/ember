//! El camino pipelined sobre TCP real (H26).
//!
//! El cliente manda varias ordenes en una sola vuelta y lee las respuestas:
//! el lote se responde en orden, cada frame llega integro, un error de
//! comando no rompe el lote y un lote grande se escribe en varios tramos
//! (RF-01.10, RF-06.17, RF-06.18).

mod support;

use std::net::SocketAddr;

use bytes::BytesMut;
use support::{fin_de_frame, spawn_test_listener, TIMEOUT};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Cliente TCP que manda un lote de ordenes en una sola escritura.
struct Cliente {
    stream: TcpStream,
    buf: BytesMut,
}

impl Cliente {
    /// Conecta con el servidor.
    async fn conectar(direccion: SocketAddr) -> Cliente {
        let stream = TcpStream::connect(direccion).await.unwrap();
        Cliente {
            stream,
            buf: BytesMut::new(),
        }
    }

    /// Manda todas las ordenes del lote en una sola escritura (pipelining).
    async fn mandar_lote(&mut self, ordenes: &[&[&str]]) {
        let mut datos = Vec::new();
        for orden in ordenes {
            datos.extend_from_slice(&support::comando_frame(orden));
        }
        self.stream.write_all(&datos).await.unwrap();
        self.stream.flush().await.unwrap();
    }

    /// Lee `cantidad` frames de respuesta completos.
    async fn leer_frames(&mut self, cantidad: usize) -> Vec<Vec<u8>> {
        let mut frames = Vec::new();
        while frames.len() < cantidad {
            if let Some(fin) = fin_de_frame(&self.buf[..]) {
                frames.push(self.buf.split_to(fin).to_vec());
                continue;
            }
            let leidos = tokio::time::timeout(TIMEOUT, self.stream.read_buf(&mut self.buf))
                .await
                .expect("el servidor no respondio a tiempo")
                .unwrap();
            assert!(leidos > 0, "el servidor cerro la conexion antes de tiempo");
        }
        frames
    }
}

// ------------------------------------------------- orden e integridad del lote

#[tokio::test]
async fn el_lote_pipelined_responde_en_orden() {
    let (direccion, token, _tarea) = spawn_test_listener(4).await;
    let mut cliente = Cliente::conectar(direccion).await;

    // Cuatro ordenes, una sola escritura.
    cliente
        .mandar_lote(&[&["SET", "k", "v"], &["GET", "k"], &["INCR", "n"], &["PING"]])
        .await;

    let frames = cliente.leer_frames(4).await;
    assert_eq!(frames[0], b"+OK\r\n".to_vec());
    assert_eq!(frames[1], b"$1\r\nv\r\n".to_vec());
    assert_eq!(frames[2], b":1\r\n".to_vec());
    assert_eq!(frames[3], b"+PONG\r\n".to_vec());

    token.cancel();
}

#[tokio::test]
async fn el_lote_pipelined_conserva_la_integridad_de_cada_frame() {
    let (direccion, token, _tarea) = spawn_test_listener(4).await;
    let mut cliente = Cliente::conectar(direccion).await;

    // Un valor con CRLF adentro y un array: cada frame tiene que llegar entero.
    cliente
        .mandar_lote(&[
            &["SET", "k", "a\r\nb"],
            &["GET", "k"],
            &["MGET", "k", "nope"],
            &["EXISTS", "k"],
        ])
        .await;

    let frames = cliente.leer_frames(4).await;
    assert_eq!(frames[0], b"+OK\r\n".to_vec());
    assert_eq!(frames[1], b"$4\r\na\r\nb\r\n".to_vec());
    assert_eq!(frames[2], b"*2\r\n$4\r\na\r\nb\r\n$-1\r\n".to_vec());
    assert_eq!(frames[3], b":1\r\n".to_vec());

    token.cancel();
}

#[tokio::test]
async fn un_error_de_comando_no_rompe_el_lote() {
    let (direccion, token, _tarea) = spawn_test_listener(4).await;
    let mut cliente = Cliente::conectar(direccion).await;

    // El error de un comando va en su lugar: el lote sigue (RF-01.6, RF-01.10).
    cliente
        .mandar_lote(&[&["SET", "k", "v"], &["FOO", "k"], &["GET", "k"]])
        .await;

    let frames = cliente.leer_frames(3).await;
    assert_eq!(frames[0], b"+OK\r\n".to_vec());
    assert_eq!(frames[1], b"-ERR unknown command 'FOO'\r\n".to_vec());
    assert_eq!(frames[2], b"$1\r\nv\r\n".to_vec());

    // La conexion sigue viva.
    cliente.mandar_lote(&[&["PING"]]).await;
    assert_eq!(cliente.leer_frames(1).await[0], b"+PONG\r\n".to_vec());

    token.cancel();
}

#[tokio::test]
async fn un_lote_grande_se_escribe_en_varios_tramos() {
    let (direccion, token, _tarea) = spawn_test_listener(4).await;
    let mut cliente = Cliente::conectar(direccion).await;

    // El lote de respuestas tiene tope de tamano (RF-06.18): 2.000 respuestas
    // bulk de 200 bytes lo pasan, asi que se escriben en varios tramos y todas
    // llegan en orden.
    let valor = "x".repeat(200);
    cliente.mandar_lote(&[&["SET", "k", valor.as_str()]]).await;
    assert_eq!(cliente.leer_frames(1).await[0], b"+OK\r\n".to_vec());

    let mut datos = Vec::new();
    for _ in 0..2_000 {
        datos.extend_from_slice(&support::comando_frame(&["GET", "k"]));
    }
    cliente.stream.write_all(&datos).await.unwrap();

    let frames = cliente.leer_frames(2_000).await;
    let esperado = format!("$200\r\n{valor}\r\n");
    assert_eq!(frames[0], esperado.as_bytes().to_vec());
    assert_eq!(frames[1_999], esperado.as_bytes().to_vec());

    token.cancel();
}
