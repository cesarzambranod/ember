//! Configuración, ciclo de vida y apagado ordenado del servidor.
//!
//! El apagado se prueba con un $CancellationToken$ explícito, sin depender de
//! la señal real $Ctrl+C$ (RNF-03.3), y el listener usa un puerto efímero
//! (RNF-03.2).

mod support;

use std::process::Command;

use ember::config::{self, parse_args, resolve_config, CliArgs, ConfigError, DEFAULT_BIND};
use std::net::IpAddr;
use support::{spawn_test_listener, spawn_test_listener_en, MapEnv, TIMEOUT};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

// ------------------------------------------------------------ T6.1 parseo CLI

#[test]
fn parse_args_acepta_las_tres_formas_de_flag() {
    let con_espacio = config::parse_args(["--port", "7000", "--shards", "4"]).unwrap();
    assert_eq!(con_espacio.port, Some(7000));
    assert_eq!(con_espacio.shards, Some(4));

    // --flag=valor equivale a --flag valor (RF-06.3).
    let con_igual = config::parse_args(["--port=7000", "--shards=4"]).unwrap();
    assert_eq!(con_igual, con_espacio);

    // Los flags cortos también (RF-06.3).
    let corto = config::parse_args(["-p", "7000", "-s", "4"]).unwrap();
    assert_eq!(corto, con_espacio);

    // El flag del barrido acepta las dos formas.
    let intervalo = config::parse_args(["--sweep-interval-ms", "250"]).unwrap();
    assert_eq!(intervalo.sweep_interval_ms, Some(250));
    let intervalo_igual = config::parse_args(["--sweep-interval-ms=250"]).unwrap();
    assert_eq!(intervalo, intervalo_igual);

    // --help es un flag sin valor.
    let ayuda = config::parse_args(["--help"]).unwrap();
    assert!(ayuda.help);
    let ayuda_corta = config::parse_args(["-h"]).unwrap();
    assert!(ayuda_corta.help);
}

#[test]
fn la_precedencia_es_cli_sobre_env_sobre_default() {
    let env = MapEnv::new()
        .with("EMBER_PORT", "7001")
        .with("EMBER_SHARDS", "8")
        .with("EMBER_SWEEP_INTERVAL_MS", "250");

    // Solo el entorno.
    let config = config::resolve_config(&CliArgs::default(), &env).unwrap();
    assert_eq!(config.port, 7001);
    assert_eq!(config.shards, 8);
    assert_eq!(config.sweep_interval_ms, 250);

    // La CLI gana al entorno (RF-06.1).
    let cli = config::parse_args(["--port", "9000"]).unwrap();
    let config = config::resolve_config(&cli, &env).unwrap();
    assert_eq!(config.port, 9000);
    assert_eq!(config.shards, 8);
    assert_eq!(config.sweep_interval_ms, 250);

    // Sin CLI ni entorno: los defaults (RF-06.1).
    let vacio = MapEnv::new();
    let config = config::resolve_config(&CliArgs::default(), &vacio).unwrap();
    assert_eq!(config.port, 6379);
    assert_eq!(config.shards, 16);
    assert_eq!(config.sweep_interval_ms, 100);
}

#[test]
fn un_flag_desconocido_o_sin_valor_es_error() {
    assert!(matches!(
        config::parse_args(["--no-existe"]),
        Err(ConfigError::UnknownFlag(_))
    ));
    assert!(matches!(
        config::parse_args(["--port"]),
        Err(ConfigError::MissingValue(_))
    ));
    assert!(matches!(
        config::parse_args(["--shards"]),
        Err(ConfigError::MissingValue(_))
    ));
}

#[test]
fn un_valor_invalido_es_error() {
    // No numérico (RF-06.5).
    assert!(matches!(
        config::parse_args(["--port", "abc"]),
        Err(ConfigError::NotANumber { .. })
    ));
    // Fuera de rango (RF-06.5).
    assert!(matches!(
        config::parse_args(["--port", "0"]),
        Err(ConfigError::OutOfRange { .. })
    ));
    assert!(matches!(
        config::parse_args(["--port", "70000"]),
        Err(ConfigError::OutOfRange { .. })
    ));
    assert!(matches!(
        config::parse_args(["--shards", "0"]),
        Err(ConfigError::OutOfRange { .. })
    ));
    assert!(matches!(
        config::parse_args(["--sweep-interval-ms", "0"]),
        Err(ConfigError::OutOfRange { .. })
    ));
    // El entorno se valida igual que la CLI (RF-06.4, RF-06.5).
    let env = MapEnv::new().with("EMBER_SHARDS", "0");
    assert!(matches!(
        config::resolve_config(&CliArgs::default(), &env),
        Err(ConfigError::OutOfRange { .. })
    ));
    let env = MapEnv::new().with("EMBER_PORT", "no-numero");
    assert!(matches!(
        config::resolve_config(&CliArgs::default(), &env),
        Err(ConfigError::NotANumber { .. })
    ));
}

// ---------------------------------------------------------- T6.3 --help y uso

#[test]
fn help_imprime_el_uso_y_sale_con_cero() {
    let salida = Command::new(env!("CARGO_BIN_EXE_ember"))
        .arg("--help")
        .output()
        .unwrap();
    assert!(
        salida.status.success(),
        "--help debe salir con 0: {:?}",
        salida.status
    );
    let texto = String::from_utf8_lossy(&salida.stdout);
    assert!(texto.contains("ember"));
    assert!(texto.contains("--port"));
    assert!(texto.contains("--shards"));
    assert!(texto.contains("--sweep-interval-ms"));
}

#[test]
fn un_flag_desconocido_sale_con_codigo_2() {
    let salida = Command::new(env!("CARGO_BIN_EXE_ember"))
        .arg("--no-existe")
        .output()
        .unwrap();
    assert_eq!(salida.status.code(), Some(2));
    assert!(!salida.stderr.is_empty(), "el error va a stderr");
}

#[test]
fn un_valor_fuera_de_rango_sale_con_codigo_2() {
    let salida = Command::new(env!("CARGO_BIN_EXE_ember"))
        .args(["--port", "0"])
        .output()
        .unwrap();
    assert_eq!(salida.status.code(), Some(2));
    assert!(!salida.stderr.is_empty(), "el error va a stderr");
}

// --------------------------------------- T6.4, T6.6 y T7.3 servidor y apagado

#[tokio::test]
async fn el_servidor_acepta_y_responde() {
    let (direccion, token, tarea) = spawn_test_listener(4).await;

    let mut cliente = TcpStream::connect(direccion).await.unwrap();
    cliente.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
    cliente.flush().await.unwrap();

    let mut buf = [0u8; 7];
    tokio::time::timeout(TIMEOUT, cliente.read_exact(&mut buf))
        .await
        .expect("el servidor no respondió")
        .unwrap();
    assert_eq!(&buf, b"+PONG\r\n");

    token.cancel();
    let salida = tokio::time::timeout(TIMEOUT, tarea)
        .await
        .expect("el servidor no terminó")
        .unwrap();
    assert!(salida.is_ok());
}

#[tokio::test]
async fn la_cancelacion_cierra_el_listener_y_los_clientes() {
    let (direccion, token, tarea) = spawn_test_listener(2).await;

    let mut cliente = TcpStream::connect(direccion).await.unwrap();
    cliente.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
    let mut buf = [0u8; 7];
    tokio::time::timeout(TIMEOUT, cliente.read_exact(&mut buf))
        .await
        .expect("el servidor no respondió")
        .unwrap();
    assert_eq!(&buf, b"+PONG\r\n");

    // Apagado: el token explícito hace de Ctrl+C (RNF-03.3).
    token.cancel();

    // El cliente ocioso ve el cierre de la conexión (RF-06.14).
    let leidos = tokio::time::timeout(TIMEOUT, cliente.read(&mut buf))
        .await
        .expect("el cliente no vio el cierre")
        .unwrap();
    assert_eq!(leidos, 0, "la conexión debería haberse cerrado");

    // Y el servidor termina: con él, los sweepers y las tareas de conexión
    // (RF-06.10, RF-06.15).
    let salida = tokio::time::timeout(TIMEOUT, tarea)
        .await
        .expect("el servidor no terminó")
        .unwrap();
    assert!(salida.is_ok());
}

#[tokio::test]
async fn el_listener_se_cierra_al_cancelar() {
    let (direccion, token, mut tarea) = spawn_test_listener(2).await;

    // El servidor está vivo: acepta una conexión.
    let mut cliente = TcpStream::connect(direccion).await.unwrap();
    cliente.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
    let mut buf = [0u8; 7];
    tokio::time::timeout(TIMEOUT, cliente.read_exact(&mut buf))
        .await
        .expect("el servidor no respondió")
        .unwrap();
    assert_eq!(&buf, b"+PONG\r\n");

    // Tras la cancelación el servidor termina: con él se caen el listener y
    // los sweepers (RF-06.10, RF-06.14).
    //
    // No se comprueba con un connect nuevo: el puerto efímero puede ser
    // reasignado a otro test que corre en paralelo (RNF-03.2) y la prueba
    // sería intermitente. La garantía es que la tarea que tenía el listener
    // terminó, y el listener se cae con ella.
    token.cancel();
    tokio::time::timeout(TIMEOUT, &mut tarea)
        .await
        .expect("el servidor no terminó")
        .unwrap()
        .unwrap();

    // Y el cliente ocioso quedó desconectado.
    let leidos = tokio::time::timeout(TIMEOUT, cliente.read(&mut buf))
        .await
        .expect("el cliente no vio el cierre")
        .unwrap();
    assert_eq!(leidos, 0, "la conexión debería haberse cerrado");
    assert!(direccion.ip().is_loopback());
}

#[tokio::test]
async fn el_listener_escucha_en_loopback() {
    let (direccion, token, tarea) = spawn_test_listener(1).await;
    // Nunca en 0.0.0.0 (RF-06.7).
    assert!(
        direccion.ip().is_loopback(),
        "dirección no loopback: {direccion}"
    );

    token.cancel();
    let salida = tokio::time::timeout(TIMEOUT, tarea)
        .await
        .expect("el servidor no terminó")
        .unwrap();
    assert!(salida.is_ok());
}

/// El bind por defecto es loopback: el servicio no queda expuesto a la red.
#[test]
fn el_bind_por_defecto_es_loopback() {
    let cli = parse_args(Vec::<String>::new()).unwrap();
    let config = resolve_config(&cli, &MapEnv::new()).unwrap();
    assert_eq!(config.bind, DEFAULT_BIND);
    assert_eq!(config.bind.to_string(), "127.0.0.1");
}

/// El bind se puede pedir por CLI o por entorno, con la precedencia de siempre.
#[test]
fn el_bind_se_pide_por_cli_y_por_entorno() {
    let cli = parse_args(["--bind", "0.0.0.0"]).unwrap();
    assert_eq!(cli.bind, Some("0.0.0.0".parse::<IpAddr>().unwrap()));
    let config = resolve_config(&cli, &MapEnv::new()).unwrap();
    assert_eq!(config.bind.to_string(), "0.0.0.0");

    // La forma --flag=valor tambien vale.
    let cli = parse_args(["--bind=::1"]).unwrap();
    let config = resolve_config(&cli, &MapEnv::new()).unwrap();
    assert_eq!(config.bind.to_string(), "::1");

    // La CLI le gana al entorno.
    let entorno = MapEnv::new().with("EMBER_BIND", "10.0.0.1");
    let cli = parse_args(["--bind", "0.0.0.0"]).unwrap();
    let config = resolve_config(&cli, &entorno).unwrap();
    assert_eq!(config.bind.to_string(), "0.0.0.0");

    // Y el entorno le gana al default.
    let cli = parse_args(Vec::<String>::new()).unwrap();
    let config = resolve_config(&cli, &entorno).unwrap();
    assert_eq!(config.bind.to_string(), "10.0.0.1");
}

/// Una direccion que no es IP es un error de uso.
#[test]
fn un_bind_invalido_es_error_de_uso() {
    let err = parse_args(["--bind", "no-es-una-ip"]).unwrap_err();
    assert!(matches!(err, ConfigError::NotAnAddress { .. }));

    let err = parse_args(["--bind"]).unwrap_err();
    assert!(matches!(err, ConfigError::MissingValue(_)));

    // Tambien desde el entorno: no se resuelve ningun nombre.
    let entorno = MapEnv::new().with("EMBER_BIND", "localhost");
    let cli = parse_args(Vec::<String>::new()).unwrap();
    let err = resolve_config(&cli, &entorno).unwrap_err();
    assert!(matches!(err, ConfigError::NotAnAddress { .. }));
}

/// El servidor escucha en la direccion configurada.
#[tokio::test]
async fn el_servidor_escucha_en_la_direccion_configurada() {
    let (direccion, token, tarea) =
        spawn_test_listener_en("0.0.0.0".parse::<IpAddr>().unwrap(), 4).await;
    assert_eq!(direccion.ip().to_string(), "0.0.0.0");
    token.cancel();
    let _ = tarea.await;

    let (direccion, token, tarea) = spawn_test_listener(4).await;
    assert_eq!(direccion.ip().to_string(), "127.0.0.1");
    token.cancel();
    let _ = tarea.await;
}
