//! Configuración de Ember: CLI > variables de entorno > defaults.
//!
//! La resolución tiene tres fuentes, en este orden (RF-06.1):
//!
//! 1. La línea de comandos.
//! 2. Las variables de entorno (`EMBER_PORT`, `EMBER_SHARDS`,
//!    `EMBER_SWEEP_INTERVAL_MS`), que son el respaldo.
//! 3. Los defaults.
//!
//! La fuente del entorno es **inyectable** (`EnvSource`) para que los tests no
//! dependan del estado global del proceso.

use std::net::{IpAddr, Ipv4Addr};

/// Puerto por defecto.
pub const DEFAULT_PORT: u16 = 6379;

/// Dirección de escucha por defecto: loopback.
pub const DEFAULT_BIND: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// Cantidad de shards por defecto.
pub const DEFAULT_SHARDS: usize = 16;

/// Intervalo del barrido de expiración por defecto, en milisegundos.
pub const DEFAULT_SWEEP_INTERVAL_MS: u64 = 100;

/// Variable de entorno del puerto.
pub const ENV_PORT: &str = "EMBER_PORT";

/// Variable de entorno de la dirección de escucha.
pub const ENV_BIND: &str = "EMBER_BIND";

/// Variable de entorno de la cantidad de shards.
pub const ENV_SHARDS: &str = "EMBER_SHARDS";

/// Variable de entorno del intervalo del barrido.
pub const ENV_SWEEP_INTERVAL_MS: &str = "EMBER_SWEEP_INTERVAL_MS";

/// Variable de entorno de la contrasena que exigen las conexiones.
///
/// Sin esta variable —y sin el flag `--requirepass`— el servidor no exige
/// autenticacion (RF-06.21).
pub const ENV_REQUIREPASS: &str = "EMBER_REQUIREPASS";

/// Texto de uso del programa.
pub const USAGE: &str = "\
ember — motor de caché y base de datos clave-valor en memoria

Uso: ember [OPCIONES]

Opciones:
  -p, --port <puerto>          Puerto de escucha (default: 6379)
      --bind <ip>              Dirección de escucha (default: 127.0.0.1)
  -s, --shards <cantidad>     Cantidad de shards del store (default: 16)
      --sweep-interval-ms <ms> Intervalo del barrido de expiración (default: 100)
      --requirepass <clave>   Contraseña que exigen las conexiones (sin clave: no se exige)
  -h, --help                  Imprime esta ayuda y termina

Variables de entorno (respaldo de la CLI):
  EMBER_PORT, EMBER_BIND, EMBER_SHARDS, EMBER_SWEEP_INTERVAL_MS, EMBER_REQUIREPASS";

/// La configuración efectiva del proceso.
///
/// El `Debug` es **manual**: la contraseña se redacta, para que imprimir la
/// configuración no la filtre (RF-06.26).
#[derive(Clone, PartialEq, Eq)]
pub struct Config {
    /// Dirección de escucha.
    ///
    /// Por defecto es loopback (`127.0.0.1`): el servicio no queda expuesto a
    /// la red. Cambiarla deja el servidor sin autenticación ni cifrado
    /// (RF-06.7, L-7).
    pub bind: IpAddr,
    /// Puerto de escucha.
    ///
    /// El puerto 0 pide un puerto efímero al sistema: solo lo usan los tests
    /// (RNF-03.2). La configuración que viene de la CLI o del entorno se valida
    /// contra `1..=65535` (RF-06.5).
    pub port: u16,
    /// Cantidad de shards del store.
    pub shards: usize,
    /// Intervalo del barrido de expiración, en milisegundos.
    pub sweep_interval_ms: u64,
    /// La contraseña que exigen las conexiones, si hay alguna.
    ///
    /// Sin contraseña, el servidor no exige autenticación (RF-06.21).
    pub requirepass: Option<String>,
}

/// El `Debug` de la configuración redacta la contraseña (RF-06.26).
impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("bind", &self.bind)
            .field("port", &self.port)
            .field("shards", &self.shards)
            .field("sweep_interval_ms", &self.sweep_interval_ms)
            .field(
                "requirepass",
                &self.requirepass.as_ref().map(|_| "<redactada>"),
            )
            .finish()
    }
}

impl Default for Config {
    fn default() -> Self {
        Config {
            bind: DEFAULT_BIND,
            port: DEFAULT_PORT,
            shards: DEFAULT_SHARDS,
            sweep_interval_ms: DEFAULT_SWEEP_INTERVAL_MS,
            requirepass: None,
        }
    }
}

/// Los valores que aparecieron en la línea de comandos.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CliArgs {
    /// Dirección de escucha pedida por la CLI, si se dio.
    pub bind: Option<IpAddr>,
    /// Puerto pedido por la CLI, si se dio.
    pub port: Option<u16>,
    /// Shards pedidos por la CLI, si se dieron.
    pub shards: Option<usize>,
    /// Intervalo pedido por la CLI, si se dio.
    pub sweep_interval_ms: Option<u64>,
    /// Contraseña pedida por la CLI, si se dio.
    pub requirepass: Option<String>,
    /// Se pidió la ayuda.
    pub help: bool,
}

impl CliArgs {
    /// Asigna un valor a un flag, en la forma `--flag=valor`.
    fn set(&mut self, flag: &str, valor: &str) -> Result<(), ConfigError> {
        match flag {
            "--bind" => self.bind = Some(parse_bind(valor, flag)?),
            "-p" | "--port" => self.port = Some(parse_port(valor, flag)?),
            "-s" | "--shards" => self.shards = Some(parse_shards(valor, flag)?),
            "--sweep-interval-ms" => self.sweep_interval_ms = Some(parse_interval(valor, flag)?),
            "--requirepass" => self.requirepass = Some(valor.to_string()),
            "-h" | "--help" => self.help = true,
            otro => return Err(ConfigError::UnknownFlag(otro.to_string())),
        }
        Ok(())
    }
}

/// Error de configuración: el proceso no arranca.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// Flag que no existe.
    #[error("flag desconocido: {0}")]
    UnknownFlag(String),
    /// Flag sin valor.
    #[error("falta el valor de {0}")]
    MissingValue(String),
    /// Valor no numérico.
    #[error("valor no numérico para {flag}: {value}")]
    NotANumber {
        /// Flag o variable de entorno donde se leyó el valor.
        flag: String,
        /// Valor rechazado.
        value: String,
    },
    /// Valor fuera del rango admitido.
    #[error("valor fuera de rango para {flag}: {value}")]
    OutOfRange {
        /// Flag o variable de entorno donde se leyó el valor.
        flag: String,
        /// Valor rechazado.
        value: String,
    },
    /// Dirección de escucha inválida.
    #[error("dirección inválida para {flag}: {value}")]
    NotAnAddress {
        /// Flag o variable de entorno donde se leyó el valor.
        flag: String,
        /// Valor rechazado.
        value: String,
    },
}

/// Fuente de variables de entorno.
///
/// Se inyecta para que los tests no dependan del entorno del proceso: un test
/// puede pasar un mapa en memoria y otro las variables reales.
pub trait EnvSource {
    /// El valor de la variable, si está definida.
    fn get(&self, key: &str) -> Option<String>;
}

/// Las variables de entorno del proceso.
#[derive(Debug, Clone, Copy, Default)]
pub struct ProcessEnv;

impl EnvSource for ProcessEnv {
    fn get(&self, key: &str) -> Option<String> {
        std::env::var(key).ok()
    }
}

/// Parsea los argumentos de la línea de comandos.
///
/// Se aceptan `--flag valor`, `--flag=valor` y los flags cortos `-p` y `-s`
/// (RF-06.3). Un flag desconocido o sin valor es un error de uso (RF-06.3).
pub fn parse_args<I, S>(args: I) -> Result<CliArgs, ConfigError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut cli = CliArgs::default();
    let mut args = args.into_iter().map(|arg| arg.as_ref().to_string());

    while let Some(arg) = args.next() {
        // Forma --flag=valor (y -p=valor).
        if let Some((flag, valor)) = arg.split_once('=') {
            cli.set(flag, valor)?;
            continue;
        }
        match arg.as_str() {
            "-h" | "--help" => cli.help = true,
            "--bind" => {
                let valor = args
                    .next()
                    .ok_or_else(|| ConfigError::MissingValue("--bind".to_string()))?;
                cli.bind = Some(parse_bind(&valor, "--bind")?);
            }
            "-p" | "--port" => {
                let valor = args
                    .next()
                    .ok_or_else(|| ConfigError::MissingValue("--port".to_string()))?;
                cli.port = Some(parse_port(&valor, "--port")?);
            }
            "-s" | "--shards" => {
                let valor = args
                    .next()
                    .ok_or_else(|| ConfigError::MissingValue("--shards".to_string()))?;
                cli.shards = Some(parse_shards(&valor, "--shards")?);
            }
            "--sweep-interval-ms" => {
                let valor = args
                    .next()
                    .ok_or_else(|| ConfigError::MissingValue("--sweep-interval-ms".to_string()))?;
                cli.sweep_interval_ms = Some(parse_interval(&valor, "--sweep-interval-ms")?);
            }
            "--requirepass" => {
                let valor = args
                    .next()
                    .ok_or_else(|| ConfigError::MissingValue("--requirepass".to_string()))?;
                cli.requirepass = Some(valor);
            }
            otro => return Err(ConfigError::UnknownFlag(otro.to_string())),
        }
    }

    Ok(cli)
}

/// Resuelve la configuración final: CLI > entorno > defaults.
///
/// La precedencia es CLI > env > default (RF-06.1): el entorno es el respaldo,
/// no el default. Los valores del entorno se validan igual que los de la CLI
/// (RF-06.5), y la validación ocurre **antes** de abrir el listener.
pub fn resolve_config(cli: &CliArgs, env: &dyn EnvSource) -> Result<Config, ConfigError> {
    let bind = match cli.bind {
        Some(direccion) => direccion,
        None => match env.get(ENV_BIND) {
            Some(valor) => parse_bind(&valor, ENV_BIND)?,
            None => DEFAULT_BIND,
        },
    };
    let port = match cli.port {
        Some(puerto) => puerto,
        None => match env.get(ENV_PORT) {
            Some(valor) => parse_port(&valor, ENV_PORT)?,
            None => DEFAULT_PORT,
        },
    };
    let shards = match cli.shards {
        Some(cantidad) => cantidad,
        None => match env.get(ENV_SHARDS) {
            Some(valor) => parse_shards(&valor, ENV_SHARDS)?,
            None => DEFAULT_SHARDS,
        },
    };
    let sweep_interval_ms = match cli.sweep_interval_ms {
        Some(intervalo) => intervalo,
        None => match env.get(ENV_SWEEP_INTERVAL_MS) {
            Some(valor) => parse_interval(&valor, ENV_SWEEP_INTERVAL_MS)?,
            None => DEFAULT_SWEEP_INTERVAL_MS,
        },
    };
    // La contrasena: CLI > entorno > default (RF-06.21). Una contrasena
    // vacia equivale a no configurar ninguna.
    let requirepass = match cli.requirepass.as_deref() {
        Some(valor) => contrasena(Some(valor.to_string())),
        None => match env.get(ENV_REQUIREPASS) {
            Some(valor) => contrasena(Some(valor)),
            None => None,
        },
    };
    Ok(Config {
        bind,
        port,
        shards,
        sweep_interval_ms,
        requirepass,
    })
}

/// La contrasena efectiva: una contrasena vacia equivale a no tenerla.
///
/// Sin contrasena el servidor no exige autenticacion, y una contrasena vacia
/// exigiria una contrasena vacia: es mejor no exigir nada (RF-06.21).
fn contrasena(valor: Option<String>) -> Option<String> {
    valor.filter(|clave| !clave.is_empty())
}

/// Parsea un puerto: un entero en `1..=65535` (RF-06.5).
fn parse_port(valor: &str, origen: &str) -> Result<u16, ConfigError> {
    let numero = valor.parse::<i64>().map_err(|_| ConfigError::NotANumber {
        flag: origen.to_string(),
        value: valor.to_string(),
    })?;
    if !(1..=65535).contains(&numero) {
        return Err(ConfigError::OutOfRange {
            flag: origen.to_string(),
            value: valor.to_string(),
        });
    }
    u16::try_from(numero).map_err(|_| ConfigError::OutOfRange {
        flag: origen.to_string(),
        value: valor.to_string(),
    })
}

/// Parsea la cantidad de shards: un entero `>= 1` (RF-06.5).
fn parse_shards(valor: &str, origen: &str) -> Result<usize, ConfigError> {
    let numero = valor.parse::<i64>().map_err(|_| ConfigError::NotANumber {
        flag: origen.to_string(),
        value: valor.to_string(),
    })?;
    if numero < 1 {
        return Err(ConfigError::OutOfRange {
            flag: origen.to_string(),
            value: valor.to_string(),
        });
    }
    usize::try_from(numero).map_err(|_| ConfigError::OutOfRange {
        flag: origen.to_string(),
        value: valor.to_string(),
    })
}

/// Parsea el intervalo del barrido: un entero `>= 1` milisegundos (RF-06.5).
fn parse_interval(valor: &str, origen: &str) -> Result<u64, ConfigError> {
    let numero = valor.parse::<i64>().map_err(|_| ConfigError::NotANumber {
        flag: origen.to_string(),
        value: valor.to_string(),
    })?;
    if numero < 1 {
        return Err(ConfigError::OutOfRange {
            flag: origen.to_string(),
            value: valor.to_string(),
        });
    }
    u64::try_from(numero).map_err(|_| ConfigError::OutOfRange {
        flag: origen.to_string(),
        value: valor.to_string(),
    })
}

/// Parsea la dirección de escucha: una IP literal (RF-06.7).
///
/// No se resuelve ningún nombre: solo direcciones IPv4 o IPv6 literales.
fn parse_bind(valor: &str, origen: &str) -> Result<IpAddr, ConfigError> {
    valor
        .parse::<IpAddr>()
        .map_err(|_| ConfigError::NotAnAddress {
            flag: origen.to_string(),
            value: valor.to_string(),
        })
}
