//! La autenticacion del servidor (H22).
//!
//! Con `requirepass` configurado, una conexion sin autenticar recibe
//! `-NOAUTH` y el comando no se ejecuta; `AUTH` con la contrasena correcta
//! habilita la conexion mientras viva, y con la incorrecta la deja como
//! estaba (RF-06.21 … RF-06.26).

mod support;

use std::net::SocketAddr;
use std::process::Stdio;

use bytes::BytesMut;
use ember::config::{parse_args, resolve_config, CliArgs, ENV_REQUIREPASS};
use support::{
    fin_de_frame, spawn_test_listener, spawn_test_listener_con_contrasena, MapEnv, TIMEOUT,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::Command;

/// La contrasena de las pruebas.
const CLAVE: &str = "secreto";

/// La ruta del binario del cliente: Cargo la construye para los tests.
const BINARIO: &str = env!("CARGO_BIN_EXE_ember-cache-cli");

/// Arma el frame RESP de una orden.
fn frame(argumentos: &[&str]) -> Vec<u8> {
    let mut datos = Vec::new();
    datos.extend_from_slice(format!("*{}\r\n", argumentos.len()).as_bytes());
    for argumento in argumentos {
        datos.extend_from_slice(b"$");
        datos.extend_from_slice(argumento.len().to_string().as_bytes());
        datos.extend_from_slice(b"\r\n");
        datos.extend_from_slice(argumento.as_bytes());
        datos.extend_from_slice(b"\r\n");
    }
    datos
}

/// Cliente TCP minimo: escribe frames y lee respuestas completas.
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

    /// Manda una orden y devuelve el frame de respuesta.
    async fn ejecutar(&mut self, argumentos: &[&str]) -> Vec<u8> {
        self.stream.write_all(&frame(argumentos)).await.unwrap();
        self.stream.flush().await.unwrap();
        self.leer_frame().await
    }

    /// Manda varios frames en una sola escritura (pipelining).
    async fn enviar_lote(&mut self, lotes: &[&[&str]]) {
        let mut datos = Vec::new();
        for argumentos in lotes {
            datos.extend_from_slice(&frame(argumentos));
        }
        self.stream.write_all(&datos).await.unwrap();
        self.stream.flush().await.unwrap();
    }

    /// Lee un frame RESP completo.
    async fn leer_frame(&mut self) -> Vec<u8> {
        loop {
            if let Some(fin) = fin_de_frame(&self.buf[..]) {
                return self.buf.split_to(fin).to_vec();
            }
            let leidos = tokio::time::timeout(TIMEOUT, self.stream.read_buf(&mut self.buf))
                .await
                .expect("el servidor no respondio a tiempo")
                .unwrap();
            assert!(leidos > 0, "el servidor cerro la conexion antes de tiempo");
        }
    }
}

// --------------------------------------------------------- el gate del servidor

#[tokio::test]
async fn un_comando_sin_autenticar_recibe_noauth() {
    let (direccion, _token, _tarea) = spawn_test_listener_con_contrasena(4, CLAVE).await;
    let mut cliente = Cliente::conectar(direccion).await;

    let respuesta = cliente.ejecutar(&["GET", "k"]).await;
    assert_eq!(
        respuesta,
        b"-NOAUTH Authentication required.\r\n".to_vec(),
        "una conexion sin autenticar no puede ejecutar comandos (RF-06.22)"
    );
}

#[tokio::test]
async fn auth_con_la_contrasena_correcta_habilita_la_conexion() {
    let (direccion, _token, _tarea) = spawn_test_listener_con_contrasena(4, CLAVE).await;
    let mut cliente = Cliente::conectar(direccion).await;

    assert_eq!(
        cliente.ejecutar(&["AUTH", CLAVE]).await,
        b"+OK\r\n".to_vec()
    );
    // Con la conexion habilitada, los comandos pasan (RF-06.23).
    assert_eq!(
        cliente.ejecutar(&["SET", "k", "v"]).await,
        b"+OK\r\n".to_vec()
    );
    assert_eq!(
        cliente.ejecutar(&["GET", "k"]).await,
        b"$1\r\nv\r\n".to_vec()
    );
}

#[tokio::test]
async fn auth_con_la_contrasena_incorrecta_no_habilita_la_conexion() {
    let (direccion, _token, _tarea) = spawn_test_listener_con_contrasena(4, CLAVE).await;
    let mut cliente = Cliente::conectar(direccion).await;

    assert_eq!(
        cliente.ejecutar(&["AUTH", "mal"]).await,
        b"-ERR invalid password\r\n".to_vec()
    );
    // La conexion sigue sin autenticar (RF-06.23).
    assert_eq!(
        cliente.ejecutar(&["GET", "k"]).await,
        b"-NOAUTH Authentication required.\r\n".to_vec()
    );
}

#[tokio::test]
async fn el_lote_pipelined_tambien_exige_autenticacion() {
    let (direccion, _token, _tarea) = spawn_test_listener_con_contrasena(4, CLAVE).await;
    let mut cliente = Cliente::conectar(direccion).await;

    // Tres ordenes en un lote: las tres reciben -NOAUTH, en orden (RF-06.22).
    cliente
        .enviar_lote(&[&["GET", "a"], &["GET", "b"], &["GET", "c"]])
        .await;
    for _ in 0..3 {
        assert_eq!(
            cliente.leer_frame().await,
            b"-NOAUTH Authentication required.\r\n".to_vec()
        );
    }
}

#[tokio::test]
async fn sin_contrasena_configurada_los_comandos_pasen() {
    let (direccion, _token, _tarea) = spawn_test_listener(4).await;
    let mut cliente = Cliente::conectar(direccion).await;

    assert_eq!(cliente.ejecutar(&["PING"]).await, b"+PONG\r\n".to_vec());
}

#[tokio::test]
async fn auth_sin_contrasena_configurada_avisa() {
    let (direccion, _token, _tarea) = spawn_test_listener(4).await;
    let mut cliente = Cliente::conectar(direccion).await;

    assert_eq!(
        cliente.ejecutar(&["AUTH", CLAVE]).await,
        b"-ERR Client sent AUTH, but no password is set. Did you mean AUTH <username> <password>?\r\n".to_vec(),
        "sin contrasena configurada, AUTH avisa (RF-06.24)"
    );
    // La conexion sigue operando normal.
    assert_eq!(cliente.ejecutar(&["PING"]).await, b"+PONG\r\n".to_vec());
}

// -------------------------------------------------------- la configuracion

#[test]
fn requirepass_se_configura_por_cli_y_por_entorno() {
    // Por la CLI, en las dos formas (RF-06.21).
    let con_espacio = parse_args(["--requirepass", "clave"]).unwrap();
    assert_eq!(con_espacio.requirepass.as_deref(), Some("clave"));
    let con_igual = parse_args(["--requirepass=clave"]).unwrap();
    assert_eq!(con_igual.requirepass.as_deref(), Some("clave"));

    // Por el entorno (RF-06.21).
    let env = MapEnv::new().with(ENV_REQUIREPASS, "del-entorno");
    let config = resolve_config(&CliArgs::default(), &env).unwrap();
    assert_eq!(config.requirepass.as_deref(), Some("del-entorno"));
}

#[test]
fn la_cli_gana_al_entorno_para_la_contrasena() {
    let env = MapEnv::new().with(ENV_REQUIREPASS, "del-entorno");
    let cli = parse_args(["--requirepass", "de-la-cli"]).unwrap();
    let config = resolve_config(&cli, &env).unwrap();
    assert_eq!(config.requirepass.as_deref(), Some("de-la-cli"));

    // Sin CLI ni entorno: no hay contrasena (RF-06.21).
    let vacio = MapEnv::new();
    let config = resolve_config(&CliArgs::default(), &vacio).unwrap();
    assert_eq!(config.requirepass, None);
}

#[test]
fn una_contrasena_vacia_equivale_a_no_tenerla() {
    let cli = parse_args(["--requirepass", ""]).unwrap();
    let config = resolve_config(&cli, &MapEnv::new()).unwrap();
    assert_eq!(config.requirepass, None);
}

#[test]
fn el_debug_de_la_configuracion_redacta_la_contrasena() {
    let cli = parse_args(["--requirepass", "secreto"]).unwrap();
    let config = resolve_config(&cli, &MapEnv::new()).unwrap();
    let depurado = format!("{config:?}");
    assert!(
        !depurado.contains("secreto"),
        "la contrasena se filtro: {depurado}"
    );
    assert!(depurado.contains("redactada"), "{depurado}");
}

// -------------------------------------------------------- el cliente del CLI

/// Corre el cliente contra el servidor y devuelve codigo, stdout y stderr.
async fn correr(
    puerto: u16,
    args: &[&str],
    entorno: Option<(&str, &str)>,
) -> (i32, String, String) {
    let mut comando = Command::new(BINARIO);
    comando.arg("--port").arg(puerto.to_string());
    for arg in args {
        comando.arg(arg);
    }
    if let Some((clave, valor)) = entorno {
        comando.env(clave, valor);
    }
    comando.stdout(Stdio::piped()).stderr(Stdio::piped());

    let salida = comando
        .output()
        .await
        .expect("no se pudo lanzar el cliente");
    (
        salida.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&salida.stdout).into_owned(),
        String::from_utf8_lossy(&salida.stderr).into_owned(),
    )
}

#[tokio::test]
async fn el_cliente_se_autentica_con_requirepass() {
    let (direccion, _token, _tarea) = spawn_test_listener_con_contrasena(4, CLAVE).await;
    let puerto = direccion.port();

    let (codigo, salida, _) = correr(puerto, &["--requirepass", CLAVE, "PING"], None).await;
    assert_eq!(codigo, 0);
    assert_eq!(salida, "PONG\n");

    // Sin contrasena, el servidor responde -NOAUTH y el cliente sale con 1
    // (RF-06.25).
    let (codigo, _, error) = correr(puerto, &["PING"], None).await;
    assert_eq!(codigo, 1);
    assert!(error.contains("NOAUTH"), "{error}");
}

#[tokio::test]
async fn el_cliente_toma_la_contrasena_del_entorno() {
    let (direccion, _token, _tarea) = spawn_test_listener_con_contrasena(4, CLAVE).await;
    let puerto = direccion.port();

    let (codigo, salida, _) = correr(puerto, &["PING"], Some((ENV_REQUIREPASS, CLAVE))).await;
    assert_eq!(codigo, 0);
    assert_eq!(salida, "PONG\n");
}
