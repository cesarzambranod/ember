//! Binario de Ember: arranque del servidor y apagado ordenado.
//!
//! El entry point es delgado: parsea la línea de comandos, resuelve la
//! configuración (CLI > entorno > defaults) y le pasa el control al servidor.
//! La lógica testeable vive en la biblioteca: `config` y `server`.

#![forbid(unsafe_code)]

use std::process::ExitCode;

use ember::config::{self, ConfigError, USAGE};
use ember::server;
use tokio_util::sync::CancellationToken;

/// Código de salida para un error de uso o de configuración.
const EXIT_USO: u8 = 2;

#[tokio::main]
async fn main() -> ExitCode {
    // 1) Línea de comandos: un flag desconocido o sin valor es un error de uso.
    let cli = match config::parse_args(std::env::args().skip(1)) {
        Ok(cli) => cli,
        Err(err) => return error_de_uso(&err),
    };
    if cli.help {
        println!("{USAGE}");
        return ExitCode::SUCCESS;
    }

    // 2) Configuración final: CLI > env > defaults, validada antes de abrir el
    //    listener (RF-06.5).
    let configuracion = match config::resolve_config(&cli, &config::ProcessEnv) {
        Ok(configuracion) => configuracion,
        Err(err) => return error_de_uso(&err),
    };

    // 3) Apagado ordenado: Ctrl+C cancela el token (RF-06.14).
    let token = CancellationToken::new();
    let apagado = token.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            apagado.cancel();
        }
    });

    // SIGTERM tambien apaga de forma ordenada (design.md §8).
    #[cfg(unix)]
    {
        let apagado = token.clone();
        tokio::spawn(async move {
            if let Ok(mut senal) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            {
                senal.recv().await;
                apagado.cancel();
            }
        });
    }

    // 4) Arranque: store -> sweepers -> listener -> aceptación de conexiones.
    let servidor = match server::bind(&configuracion, token.clone()).await {
        Ok(servidor) => servidor,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };
    println!(
        "ember {} escuchando en {}",
        env!("CARGO_PKG_VERSION"),
        servidor.direccion()
    );

    if let Err(err) = servidor.serve(token).await {
        eprintln!("error: {err}");
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}

/// Imprime el error y el uso a stderr, y devuelve el código de salida de uso.
fn error_de_uso(err: &ConfigError) -> ExitCode {
    eprintln!("error: {err}");
    eprintln!("{USAGE}");
    ExitCode::from(EXIT_USO)
}
