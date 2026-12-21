//! Flags del cliente de linea de comandos.
//!
//! El parsing es propio, como el del servidor (`config.rs`): sin
//! dependencias nuevas y con los mismos codigos de salida (2 para un error de
//! uso).

/// Direccion por defecto del servidor.
pub const DEFAULT_HOST: &str = "127.0.0.1";

/// Puerto por defecto del servidor.
pub const DEFAULT_PORT: u16 = 6379;

/// Texto de uso del programa.
pub const USAGE: &str = "\
ember-cache-cli — cliente de linea de comandos para un servidor Ember

Uso:
  ember-cache-cli [OPCIONES] [COMANDO [ARG ...]]

Opciones:
  -p, --port <puerto>   Puerto del servidor (default: 6379)
      --host <host>     Direccion del servidor (default: 127.0.0.1)
      --url <url>       redis://<host>:<puerto> (tiene prioridad sobre --host y --port)
      --raw             Muestra el frame crudo de la respuesta, sin interpretarlo
      --pipe            Lee ordenes de stdin y escribe los frames crudos
      --requirepass <clave> Contrasena con la que se autentica (RF-06.25)
  -h, --help            Imprime esta ayuda y termina

Sin COMANDO el cliente entra en modo REPL: lee ordenes de stdin hasta EOF o QUIT.

Ejemplos:
  ember-cache-cli --port 6379 PING
  ember-cache-cli --port 6379 SET clave valor
  ember-cache-cli --port 6379 MGET clave otra
  echo PING | ember-cache-cli --port 6379 --pipe";

/// Los flags del cliente, ya validados.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Args {
    /// Direccion del servidor.
    pub host: String,
    /// Puerto del servidor.
    pub port: u16,
    /// URL de conexion, si se pidio.
    pub url: Option<String>,
    /// Mostrar el frame crudo en lugar del valor interpretado.
    pub raw: bool,
    /// Modo pipe: leer ordenes de stdin y emitir frames crudos.
    pub pipe: bool,
    /// La contrasena con la que se autentica, si se dio.
    pub requirepass: Option<String>,
    /// Se pidio la ayuda.
    pub help: bool,
    /// La orden a ejecutar, con sus argumentos.
    pub comando: Vec<String>,
}

impl Default for Args {
    fn default() -> Self {
        Args {
            host: DEFAULT_HOST.to_string(),
            port: DEFAULT_PORT,
            url: None,
            raw: false,
            pipe: false,
            requirepass: None,
            help: false,
            comando: Vec::new(),
        }
    }
}

/// La direccion del servidor a la que se conecta el cliente.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Destino {
    /// Direccion del servidor.
    pub host: String,
    /// Puerto del servidor.
    pub port: u16,
}

impl Destino {
    /// La etiqueta que aparece en el prompt del REPL.
    pub fn etiqueta(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

/// Error de uso del cliente: el proceso no arranca.
#[derive(Debug, thiserror::Error)]
pub enum ArgsError {
    /// Flag que no existe.
    #[error("flag desconocido: {0}")]
    UnknownFlag(String),
    /// Flag sin valor.
    #[error("falta el valor de {0}")]
    MissingValue(String),
    /// Puerto que no es un numero valido.
    #[error("puerto invalido: {0}")]
    InvalidPort(String),
    /// URL que no se puede interpretar.
    #[error("URL invalida: {0}")]
    InvalidUrl(String),
}

impl Args {
    /// Parsea los argumentos de la linea de comandos.
    ///
    /// El primer argumento que no es un flag corta el parsing: a partir de ahi
    /// todo es la orden y sus argumentos (RF-08.5).
    pub fn parse(argv: &[String]) -> Result<Args, ArgsError> {
        let mut args = Args::default();
        let mut index = 0;
        while index < argv.len() {
            let actual = argv[index].as_str();
            if !actual.starts_with('-') || actual == "-" {
                args.comando = argv[index..].to_vec();
                break;
            }
            let (flag, valor_inline) = match actual.split_once('=') {
                Some((flag, valor)) => (flag, Some(valor.to_string())),
                None => (actual, None),
            };
            match flag {
                "-p" | "--port" => {
                    let valor = valor(argv, &mut index, flag, valor_inline)?;
                    args.port = valor
                        .parse::<u16>()
                        .map_err(|_| ArgsError::InvalidPort(valor))?;
                }
                "--host" => {
                    args.host = valor(argv, &mut index, flag, valor_inline)?;
                }
                "--url" => {
                    args.url = Some(valor(argv, &mut index, flag, valor_inline)?);
                }
                "--raw" => args.raw = true,
                "--pipe" => args.pipe = true,
                "--requirepass" => {
                    args.requirepass = Some(valor(argv, &mut index, flag, valor_inline)?);
                }
                "-h" | "--help" => args.help = true,
                otro => return Err(ArgsError::UnknownFlag(otro.to_string())),
            }
            index += 1;
        }
        Ok(args)
    }

    /// El destino de la conexion: la URL tiene prioridad (RF-08.5).
    pub fn destino(&self) -> Result<Destino, ArgsError> {
        match &self.url {
            Some(url) => parse_url(url),
            None => Ok(Destino {
                host: self.host.clone(),
                port: self.port,
            }),
        }
    }
}

/// Toma el valor de un flag: el pegado con `=` o el argumento siguiente.
fn valor(
    argv: &[String],
    index: &mut usize,
    flag: &str,
    inline: Option<String>,
) -> Result<String, ArgsError> {
    if let Some(valor) = inline {
        return Ok(valor);
    }
    let siguiente = *index + 1;
    match argv.get(siguiente) {
        Some(valor) => {
            *index = siguiente;
            Ok(valor.clone())
        }
        None => Err(ArgsError::MissingValue(flag.to_string())),
    }
}

/// Parsea una URL `redis://<host>:<puerto>`.
fn parse_url(url: &str) -> Result<Destino, ArgsError> {
    let resto = url
        .strip_prefix("redis://")
        .ok_or_else(|| ArgsError::InvalidUrl(url.to_string()))?;
    let (host, port) = match resto.rsplit_once(':') {
        Some((host, puerto)) => {
            let puerto = puerto
                .parse::<u16>()
                .map_err(|_| ArgsError::InvalidUrl(url.to_string()))?;
            (host.to_string(), puerto)
        }
        None => (resto.to_string(), DEFAULT_PORT),
    };
    if host.is_empty() {
        return Err(ArgsError::InvalidUrl(url.to_string()));
    }
    Ok(Destino { host, port })
}

/// Divide una linea de orden en argumentos, como lo haria una shell.
///
/// Las comillas simples y dobles agrupan: `SET clave "un valor"` son tres
/// argumentos.
pub fn dividir_linea(linea: &str) -> Vec<String> {
    let mut partes: Vec<String> = Vec::new();
    let mut actual = String::new();
    let mut comilla: Option<char> = None;
    let mut hay_actual = false;
    for caracter in linea.chars() {
        match comilla {
            Some(abierta) => {
                if caracter == abierta {
                    comilla = None;
                } else {
                    actual.push(caracter);
                }
            }
            None => {
                if caracter == '"' || caracter == '\'' {
                    comilla = Some(caracter);
                    hay_actual = true;
                } else if caracter.is_whitespace() {
                    if hay_actual {
                        partes.push(std::mem::take(&mut actual));
                        hay_actual = false;
                    }
                } else {
                    actual.push(caracter);
                    hay_actual = true;
                }
            }
        }
    }
    if hay_actual {
        partes.push(actual);
    }
    partes
}
