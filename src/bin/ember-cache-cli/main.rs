//! `ember-cache-cli`: cliente de linea de comandos para un servidor Ember.
//!
//! Habla RESP por TCP con los comandos que Ember soporta (H15) y presenta la
//! respuesta en el formato inline del `redis-cli`.
//!
//! Tres modos:
//!
//! - Una orden por invocacion: `ember-cache-cli --port 6379 GET clave`.
//! - REPL: sin orden, lee lineas de `stdin` hasta EOF o `QUIT`.
//! - Pipe: `--pipe` lee ordenes de `stdin` y escribe los frames crudos.
//!
//! Codigos de salida: 0 si todo fue bien, 1 si el servidor respondio con error
//! o fallo la conexion, 2 si hay un error de uso (RF-08.6).

#![forbid(unsafe_code)]

mod args;
mod client;
mod format;

use std::process::ExitCode;

use args::{Args, Destino, USAGE};
use client::{CliError, Cliente};
use ember::config::ENV_REQUIREPASS;
use ember::protocol::RespValue;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[tokio::main]
async fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    match ejecutar(&argv).await {
        Ok(codigo) => codigo,
        Err(err) => {
            eprintln!("{err}");
            ExitCode::from(1)
        }
    }
}

/// Conecta con el servidor y elige el modo segun los flags.
async fn ejecutar(argv: &[String]) -> Result<ExitCode, CliError> {
    let args = match Args::parse(argv) {
        Ok(args) => args,
        Err(err) => {
            eprintln!("{err}");
            eprintln!();
            eprintln!("{USAGE}");
            return Ok(ExitCode::from(2));
        }
    };
    if args.help {
        println!("{USAGE}");
        return Ok(ExitCode::SUCCESS);
    }
    let destino = match args.destino() {
        Ok(destino) => destino,
        Err(err) => {
            eprintln!("{err}");
            return Ok(ExitCode::from(2));
        }
    };

    let mut cliente = Cliente::conectar(&destino.host, destino.port).await?;
    // Con contrasena, el cliente se autentica antes de la primera orden
    // (RF-06.25).
    if let Some(contrasena) = contrasena(&args) {
        let (valor, _) = cliente.ejecutar(&["AUTH".to_string(), contrasena]).await?;
        if let RespValue::Error(mensaje) = valor {
            eprintln!("(error) {mensaje}");
            return Ok(ExitCode::from(1));
        }
    }
    if args.pipe {
        return modo_pipe(&mut cliente).await;
    }
    if args.comando.is_empty() {
        return modo_repl(&mut cliente, &destino).await;
    }
    modo_orden(&mut cliente, &args).await
}

/// Ejecuta una orden y muestra su respuesta.
async fn modo_orden(cliente: &mut Cliente, args: &Args) -> Result<ExitCode, CliError> {
    let (valor, frame) = cliente.ejecutar(&args.comando).await?;
    let es_error = matches!(valor, RespValue::Error(_));
    if args.raw {
        escribir(&frame).await?;
    } else {
        match &valor {
            RespValue::Error(mensaje) => {
                eprintln!("(error) {mensaje}");
            }
            otro => {
                let mut texto = format::inline(otro);
                texto.push_str(&String::from_utf8_lossy(format::SALTO));
                escribir(texto.as_bytes()).await?;
            }
        }
    }
    Ok(codigo_de_salida(es_error))
}

/// Modo REPL: lee ordenes de stdin hasta EOF o QUIT.
async fn modo_repl(cliente: &mut Cliente, destino: &Destino) -> Result<ExitCode, CliError> {
    let entrada = BufReader::new(tokio::io::stdin());
    let mut lineas = entrada.lines();
    let mut hubo_error = false;
    loop {
        let mut prompt = destino.etiqueta();
        prompt.push_str("> ");
        escribir(prompt.as_bytes()).await?;

        let Some(linea) = lineas.next_line().await? else {
            break;
        };
        let linea = linea.trim();
        if linea.is_empty() {
            continue;
        }
        if linea.eq_ignore_ascii_case("quit") {
            break;
        }
        let argumentos = args::dividir_linea(linea);
        if argumentos.is_empty() {
            continue;
        }
        let (valor, frame) = cliente.ejecutar(&argumentos).await?;
        if matches!(valor, RespValue::Error(_)) {
            hubo_error = true;
            if let RespValue::Error(mensaje) = &valor {
                eprintln!("(error) {mensaje}");
            }
        } else {
            let mut texto = format::inline(&valor);
            texto.push_str(&String::from_utf8_lossy(format::SALTO));
            escribir(texto.as_bytes()).await?;
        }
        if argumentos.iter().any(|a| a.eq_ignore_ascii_case("QUIT")) {
            break;
        }
        let _ = frame;
    }
    Ok(codigo_de_salida(hubo_error))
}

/// Modo pipe: lee ordenes de stdin y escribe los frames crudos.
///
/// Es el modo de banco de pruebas: la salida es el protocolo, sin
/// interpretarlo (RF-08.3).
async fn modo_pipe(cliente: &mut Cliente) -> Result<ExitCode, CliError> {
    let entrada = BufReader::new(tokio::io::stdin());
    let mut lineas = entrada.lines();
    let mut hubo_error = false;
    while let Some(linea) = lineas.next_line().await? {
        let linea = linea.trim();
        if linea.is_empty() {
            continue;
        }
        let argumentos = args::dividir_linea(linea);
        if argumentos.is_empty() {
            continue;
        }
        let (valor, frame) = cliente.ejecutar(&argumentos).await?;
        if matches!(valor, RespValue::Error(_)) {
            hubo_error = true;
        }
        escribir(&frame).await?;
    }
    Ok(codigo_de_salida(hubo_error))
}

/// Escribe bytes en la salida estandar y la vacia.
async fn escribir(datos: &[u8]) -> Result<(), CliError> {
    let mut salida = tokio::io::stdout();
    salida.write_all(datos).await?;
    salida.flush().await?;
    Ok(())
}

/// La contrasena con la que se autentica el cliente.
///
/// El flag gana sobre el entorno (RF-06.25); una contrasena vacia no
/// autentica.
fn contrasena(args: &Args) -> Option<String> {
    args.requirepass
        .clone()
        .or_else(|| std::env::var(ENV_REQUIREPASS).ok())
        .filter(|clave| !clave.is_empty())
}

/// El codigo de salida segun haya habido un error del servidor.
fn codigo_de_salida(hubo_error: bool) -> ExitCode {
    if hubo_error {
        ExitCode::from(1)
    } else {
        ExitCode::SUCCESS
    }
}
