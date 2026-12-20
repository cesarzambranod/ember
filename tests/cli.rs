//! Integracion del cliente `ember-cache-cli` contra un servidor real.
//!
//! El cliente se ejecuta como proceso aparte —es un binario— y se le habla por
//! TCP: el test verifica lo que ve un operador, no las funciones internas.

mod support;

use std::process::Stdio;

use support::spawn_test_listener;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

/// La ruta del binario del cliente: Cargo la construye para los tests.
const BINARIO: &str = env!("CARGO_BIN_EXE_ember-cache-cli");

/// El salto de linea de la salida.
const SALTO: &str = "\n";

/// El terminador de linea del protocolo RESP.
const CRLF: &str = "\r\n";

/// Levanta un servidor de pruebas y devuelve su puerto.
async fn servidor() -> u16 {
    let (direccion, _token, _tarea) = spawn_test_listener(4).await;
    direccion.port()
}

/// Corre el cliente contra el servidor y devuelve codigo, stdout y stderr.
async fn correr(puerto: u16, args: &[&str], entrada: &str) -> (i32, String, String) {
    let mut comando = Command::new(BINARIO);
    comando.arg("--port").arg(puerto.to_string());
    for arg in args {
        comando.arg(arg);
    }
    if !entrada.is_empty() {
        comando.stdin(Stdio::piped());
    }
    comando.stdout(Stdio::piped()).stderr(Stdio::piped());

    let mut hijo = comando.spawn().expect("no se pudo lanzar el cliente");
    if !entrada.is_empty() {
        let mut stdin = hijo.stdin.take().expect("el cliente no tiene stdin");
        stdin
            .write_all(entrada.as_bytes())
            .await
            .expect("no se pudo escribir la entrada");
        drop(stdin);
    }
    let salida = hijo
        .wait_with_output()
        .await
        .expect("no se pudo esperar al cliente");
    (
        salida.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&salida.stdout).into_owned(),
        String::from_utf8_lossy(&salida.stderr).into_owned(),
    )
}

// ------------------------------------------------------------------ una orden

#[tokio::test]
async fn ping_responde_pong() {
    let puerto = servidor().await;
    let (codigo, salida, _) = correr(puerto, &["PING"], "").await;
    assert_eq!(codigo, 0);
    assert_eq!(salida, format!("PONG{SALTO}"));
}

#[tokio::test]
async fn set_y_get_intercambian_el_valor() {
    let puerto = servidor().await;
    let (codigo, salida, _) = correr(puerto, &["SET", "clave", "valor"], "").await;
    assert_eq!(codigo, 0);
    assert_eq!(salida, format!("OK{SALTO}"));

    let (codigo, salida, _) = correr(puerto, &["GET", "clave"], "").await;
    assert_eq!(codigo, 0);
    assert_eq!(salida, format!("valor{SALTO}"));
}

#[tokio::test]
async fn una_clave_inexistente_devuelve_nil() {
    let puerto = servidor().await;
    let (codigo, salida, _) = correr(puerto, &["GET", "no-existe"], "").await;
    assert_eq!(codigo, 0);
    assert_eq!(salida, format!("(nil){SALTO}"));
}

#[tokio::test]
async fn type_devuelve_el_tipo_de_la_clave() {
    let puerto = servidor().await;
    correr(puerto, &["SET", "clave", "valor"], "").await;
    let (codigo, salida, _) = correr(puerto, &["TYPE", "clave"], "").await;
    assert_eq!(codigo, 0);
    assert_eq!(salida, format!("string{SALTO}"));
}

#[tokio::test]
async fn los_contadores_devuelven_el_nuevo_valor() {
    let puerto = servidor().await;
    let (codigo, salida, _) = correr(puerto, &["INCR", "contador"], "").await;
    assert_eq!(codigo, 0);
    assert_eq!(salida, format!("1{SALTO}"));

    let (codigo, salida, _) = correr(puerto, &["INCRBY", "contador", "5"], "").await;
    assert_eq!(codigo, 0);
    assert_eq!(salida, format!("6{SALTO}"));
}

#[tokio::test]
async fn mget_devuelve_el_array_con_un_elemento_por_clave() {
    let puerto = servidor().await;
    correr(puerto, &["SET", "clave", "valor"], "").await;
    let (codigo, salida, _) = correr(puerto, &["MGET", "clave", "no-existe"], "").await;
    assert_eq!(codigo, 0);
    assert_eq!(salida, format!("1) \"valor\"{SALTO}2) (nil){SALTO}"));
}

#[tokio::test]
async fn un_error_del_servidor_sale_con_codigo_uno() {
    let puerto = servidor().await;
    let (codigo, salida, error) = correr(puerto, &["COMANDO_INEXISTENTE"], "").await;
    assert_eq!(codigo, 1);
    assert!(salida.is_empty(), "el error va por stderr: {salida}");
    assert!(
        error.contains("unknown command"),
        "stderr inesperado: {error}"
    );
}

// --------------------------------------------------------------------- modos

#[tokio::test]
async fn el_modo_raw_muestra_el_frame_crudo() {
    let puerto = servidor().await;
    correr(puerto, &["SET", "clave", "v"], "").await;
    let (codigo, salida, _) = correr(puerto, &["--raw", "GET", "clave"], "").await;
    assert_eq!(codigo, 0);
    assert_eq!(salida, format!("$1{CRLF}v{CRLF}"));
}

#[tokio::test]
async fn el_modo_pipe_escribe_los_frames_crudos() {
    let puerto = servidor().await;
    let (codigo, salida, _) = correr(puerto, &["--pipe"], &format!("PING{SALTO}")).await;
    assert_eq!(codigo, 0);
    assert_eq!(salida, format!("+PONG{CRLF}"));
}

#[tokio::test]
async fn el_repl_ejecuta_hasta_quit() {
    let puerto = servidor().await;
    let entrada = format!("PING{SALTO}QUIT{SALTO}");
    let (codigo, salida, _) = correr(puerto, &[], &entrada).await;
    assert_eq!(codigo, 0);
    assert!(salida.contains("PONG"), "el REPL no respondio: {salida}");
    assert!(
        salida.contains("> "),
        "el REPL no muestra el prompt: {salida}"
    );
}

#[tokio::test]
async fn la_url_apunta_al_servidor() {
    let (direccion, _token, _tarea) = spawn_test_listener(4).await;
    let url = format!("redis://127.0.0.1:{}", direccion.port());
    let salida = Command::new(BINARIO)
        .arg("--url")
        .arg(&url)
        .arg("PING")
        .output()
        .await
        .expect("no se pudo lanzar el cliente");
    assert!(salida.status.success());
    assert_eq!(
        String::from_utf8_lossy(&salida.stdout),
        format!("PONG{SALTO}")
    );
}

// -------------------------------------------------------------------- errores

#[tokio::test]
async fn un_flag_desconocido_sale_con_codigo_dos() {
    let puerto = servidor().await;
    let (codigo, _, error) = correr(puerto, &["--bandera-inventada"], "").await;
    assert_eq!(codigo, 2);
    assert!(
        error.contains("flag desconocido"),
        "stderr inesperado: {error}"
    );
}

#[tokio::test]
async fn un_servidor_inalcanzable_sale_con_codigo_uno() {
    // El puerto 1 no tiene un servidor escuchando en loopback.
    let (codigo, _, error) = correr(1, &["PING"], "").await;
    assert_eq!(codigo, 1);
    assert!(
        error.contains("no se pudo conectar"),
        "stderr inesperado: {error}"
    );
}
