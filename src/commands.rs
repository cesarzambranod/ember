//! Enum de comandos, parsing de aridad/opciones y ejecución contra el store.
//!
//! Esta capa conoce la **semántica** de los 10 comandos del MVP y nada más: no
//! toca sockets ni framing (design.md §3). El flujo tiene dos pasos:
//!
//! 1. `parse_command` toma los elementos del array RESP y devuelve un `Command`
//!    validado, o un `EmberError` de aridad, sintaxis o comando desconocido.
//!    Un comando inválido **nunca** llega al store (RF-02.22).
//! 2. `execute_command` ejecuta el comando contra el store y devuelve la
//!    respuesta **ya serializada** en `Bytes` (D-7): el ejecutor no conoce el
//!    socket y el transporte no conoce la semántica.
//!
//! Los nombres de comando se comparan con `eq_ignore_ascii_case` (RF-02.23) y
//! los sentinelas de `TTL`/`PTTL` son los de Redis: `-1` sin TTL y `-2`
//! inexistente (RNF-04.2).

use std::time::Duration;

use bytes::Bytes;

use crate::error::EmberError;
use crate::protocol::{
    encode_bulk, encode_bulk_nil, encode_error, encode_integer, encode_simple_string,
};
use crate::store::{EmberStore, Ttl};

/// Un comando del protocolo, ya parseado y validado.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// `PING` o `PING <mensaje>`.
    Ping {
        /// Mensaje a devolver; `None` responde `+PONG`.
        message: Option<Bytes>,
    },
    /// `GET <clave>`.
    Get {
        /// Clave a leer.
        key: Bytes,
    },
    /// `SET <clave> <valor> [EX <segundos> | PX <milisegundos>]`.
    Set {
        /// Clave a escribir.
        key: Bytes,
        /// Valor a almacenar.
        value: Bytes,
        /// TTL opcional; `None` quita el TTL previo (RF-02.8).
        ttl: Option<Duration>,
    },
    /// `DEL <clave> [<clave> ...]`.
    Del {
        /// Claves a eliminar.
        keys: Vec<Bytes>,
    },
    /// `EXISTS <clave> [<clave> ...]`.
    Exists {
        /// Claves a consultar.
        keys: Vec<Bytes>,
    },
    /// `TTL <clave>`.
    Ttl {
        /// Clave a consultar.
        key: Bytes,
    },
    /// `PTTL <clave>`.
    Pttl {
        /// Clave a consultar.
        key: Bytes,
    },
    /// `EXPIRE <clave> <segundos>`.
    Expire {
        /// Clave a expirar.
        key: Bytes,
        /// TTL a aplicar; `Duration::ZERO` borra la clave (RF-02.14).
        ttl: Duration,
    },
    /// `INCR <clave>`.
    Incr {
        /// Clave del contador.
        key: Bytes,
    },
    /// `DECR <clave>`.
    Decr {
        /// Clave del contador.
        key: Bytes,
    },
}

/// Parsea un comando a partir de los elementos del array RESP.
///
/// `args[0]` es el nombre del comando y el resto son sus argumentos. El nombre
/// se compara case-insensitivamente (RF-02.23) y la aridad se valida antes de
/// devolver: un comando mal formado nunca toca el store (RF-02.22).
pub fn parse_command(args: &[Bytes]) -> Result<Command, EmberError> {
    let Some((nombre, argumentos)) = args.split_first() else {
        // Un array vacío no tiene comando al que atribuir la aridad: es error
        // de aridad y no de protocolo, para que la conexión no se cierre.
        return Err(EmberError::WrongArity { command: "" });
    };

    let nombre = match std::str::from_utf8(nombre) {
        Ok(texto) => texto,
        Err(_) => {
            return Err(EmberError::UnknownCommand {
                command: String::from_utf8_lossy(nombre).into_owned(),
            })
        }
    };

    if nombre.eq_ignore_ascii_case("PING") {
        return match argumentos.len() {
            0 => Ok(Command::Ping { message: None }),
            1 => Ok(Command::Ping {
                message: Some(argumentos[0].clone()),
            }),
            _ => Err(EmberError::WrongArity { command: "PING" }),
        };
    }

    if nombre.eq_ignore_ascii_case("GET") {
        return match argumentos.len() {
            1 => Ok(Command::Get {
                key: argumentos[0].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "GET" }),
        };
    }

    if nombre.eq_ignore_ascii_case("SET") {
        return parse_set(argumentos);
    }

    if nombre.eq_ignore_ascii_case("DEL") {
        return match argumentos.len() {
            0 => Err(EmberError::WrongArity { command: "DEL" }),
            _ => Ok(Command::Del {
                keys: argumentos.to_vec(),
            }),
        };
    }

    if nombre.eq_ignore_ascii_case("EXISTS") {
        return match argumentos.len() {
            0 => Err(EmberError::WrongArity { command: "EXISTS" }),
            _ => Ok(Command::Exists {
                keys: argumentos.to_vec(),
            }),
        };
    }

    if nombre.eq_ignore_ascii_case("TTL") {
        return match argumentos.len() {
            1 => Ok(Command::Ttl {
                key: argumentos[0].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "TTL" }),
        };
    }

    if nombre.eq_ignore_ascii_case("PTTL") {
        return match argumentos.len() {
            1 => Ok(Command::Pttl {
                key: argumentos[0].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "PTTL" }),
        };
    }

    if nombre.eq_ignore_ascii_case("EXPIRE") {
        return match argumentos.len() {
            2 => {
                let segundos = parse_expire_seconds(&argumentos[1])?;
                // Un TTL <= 0 borra la clave (RF-02.14). Duration no admite
                // negativos, así que el caso se resuelve en cero.
                let ttl = Duration::from_secs(u64::try_from(segundos).unwrap_or(0));
                Ok(Command::Expire {
                    key: argumentos[0].clone(),
                    ttl,
                })
            }
            _ => Err(EmberError::WrongArity { command: "EXPIRE" }),
        };
    }

    if nombre.eq_ignore_ascii_case("INCR") {
        return match argumentos.len() {
            1 => Ok(Command::Incr {
                key: argumentos[0].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "INCR" }),
        };
    }

    if nombre.eq_ignore_ascii_case("DECR") {
        return match argumentos.len() {
            1 => Ok(Command::Decr {
                key: argumentos[0].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "DECR" }),
        };
    }

    Err(EmberError::UnknownCommand {
        command: nombre.to_string(),
    })
}

/// Parsea `SET <clave> <valor> [EX <segundos> | PX <milisegundos>]`.
///
/// La validación de las opciones ocurre **antes** de tocar el store: un TTL
/// inválido o un error de sintaxis no deja la clave modificada (RF-02.5,
/// RF-02.6, RF-02.7, RF-02.24).
fn parse_set(argumentos: &[Bytes]) -> Result<Command, EmberError> {
    match argumentos.len() {
        0 | 1 => Err(EmberError::WrongArity { command: "SET" }),
        2 => Ok(Command::Set {
            key: argumentos[0].clone(),
            value: argumentos[1].clone(),
            ttl: None,
        }),
        4 => {
            let opcion = std::str::from_utf8(&argumentos[2]).map_err(|_| EmberError::Syntax)?;
            let ttl = if opcion.eq_ignore_ascii_case("EX") {
                Duration::from_secs(parse_set_ttl(&argumentos[3])?)
            } else if opcion.eq_ignore_ascii_case("PX") {
                Duration::from_millis(parse_set_ttl(&argumentos[3])?)
            } else {
                return Err(EmberError::Syntax);
            };
            Ok(Command::Set {
                key: argumentos[0].clone(),
                value: argumentos[1].clone(),
                ttl: Some(ttl),
            })
        }
        6 => {
            // EX y PX juntos: error de sintaxis (RF-02.7).
            Err(EmberError::Syntax)
        }
        _ => Err(EmberError::WrongArity { command: "SET" }),
    }
}

/// Parsea el TTL de las opciones de `SET`: un entero >= 1.
///
/// Un valor no numérico produce el error de Redis (`NotAnInteger`) y un valor
/// <= 0 produce "invalid expire time" (`InvalidExpireTime`) (RF-02.5, RF-02.6).
fn parse_set_ttl(valor: &[u8]) -> Result<u64, EmberError> {
    let numero = std::str::from_utf8(valor)
        .ok()
        .and_then(|texto| texto.parse::<i64>().ok())
        .ok_or(EmberError::NotAnInteger)?;
    if numero < 1 {
        return Err(EmberError::InvalidExpireTime { command: "SET" });
    }
    u64::try_from(numero).map_err(|_| EmberError::InvalidExpireTime { command: "SET" })
}

/// Parsea los segundos de `EXPIRE <clave> <segundos>`.
///
/// Acepta valores negativos: con un TTL <= 0 la clave se borra (RF-02.14).
fn parse_expire_seconds(valor: &[u8]) -> Result<i64, EmberError> {
    std::str::from_utf8(valor)
        .ok()
        .and_then(|texto| texto.parse::<i64>().ok())
        .ok_or(EmberError::NotAnInteger)
}

/// Ejecuta un comando contra el store y devuelve la respuesta serializada.
///
/// El `Ok` es el frame RESP completo (D-7). Los errores de semántica —valor no
/// entero, overflow— se propagan como `EmberError` para que el transporte los
/// serialice con `encode_error_frame` (RF-02.17, RF-02.18).
pub fn execute_command(cmd: &Command, store: &EmberStore) -> Result<Bytes, EmberError> {
    let respuesta = match cmd {
        Command::Ping { message: None } => encode_simple_string("PONG"),
        Command::Ping {
            message: Some(mensaje),
        } => encode_bulk(mensaje),
        Command::Get { key } => match store.get(key) {
            Some(valor) => encode_bulk(&valor),
            None => encode_bulk_nil(),
        },
        Command::Set { key, value, ttl } => {
            store.set(key.clone(), value.clone(), *ttl);
            encode_simple_string("OK")
        }
        Command::Del { keys } => encode_integer(cantidad(store.del_many(keys))),
        Command::Exists { keys } => encode_integer(cantidad(store.exists_many(keys))),
        Command::Ttl { key } => match store.ttl(key) {
            Ttl::Missing => encode_integer(-2),
            Ttl::NoExpiry => encode_integer(-1),
            Ttl::ExpiresIn(restante) => encode_integer(segundos(restante)),
        },
        Command::Pttl { key } => match store.pttl(key) {
            Ttl::Missing => encode_integer(-2),
            Ttl::NoExpiry => encode_integer(-1),
            Ttl::ExpiresIn(restante) => encode_integer(milisegundos(restante)),
        },
        Command::Expire { key, ttl } => {
            if store.expire(key, *ttl) {
                encode_integer(1)
            } else {
                encode_integer(0)
            }
        }
        Command::Incr { key } => encode_integer(store.incr(key)?),
        Command::Decr { key } => encode_integer(store.decr(key)?),
    };
    Ok(respuesta)
}

/// Convierte un error de Ember en su frame RESP: `-ERR <mensaje>\r\n`.
///
/// El frame se arma con los encoders de `protocol.rs`, que son la fuente única
/// del formato. Vive en `commands.rs` y no en `error.rs` porque `error.rs` no
/// puede depender de `protocol.rs` (regla de dependencia, design.md §2).
pub fn encode_error_frame(err: &EmberError) -> Bytes {
    encode_error(&err.to_string())
}

/// Convierte una cantidad de claves en el entero de la respuesta.
fn cantidad(valor: usize) -> i64 {
    i64::try_from(valor).unwrap_or(i64::MAX)
}

/// Convierte un plazo restante en segundos enteros.
fn segundos(restante: Duration) -> i64 {
    i64::try_from(restante.as_secs()).unwrap_or(i64::MAX)
}

/// Convierte un plazo restante en milisegundos enteros.
fn milisegundos(restante: Duration) -> i64 {
    i64::try_from(restante.as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::support::ManualClock;
    use std::sync::Arc;

    /// Construye los argumentos de un comando a partir de texto.
    fn args(partes: &[&str]) -> Vec<Bytes> {
        partes
            .iter()
            .map(|parte| Bytes::copy_from_slice(parte.as_bytes()))
            .collect()
    }

    /// Ejecuta una linea de comando contra el store.
    fn ejecutar(linea: &[&str], store: &EmberStore) -> Result<Bytes, EmberError> {
        let cmd = parse_command(&args(linea))?;
        execute_command(&cmd, store)
    }

    /// Ejecuta una linea de comando y devuelve el frame, sea de exito o de error.
    ///
    /// Es lo mismo que hara el transporte (H7): el frame es lo que ve el cliente.
    fn frame(linea: &[&str], store: &EmberStore) -> Bytes {
        match ejecutar(linea, store) {
            Ok(bytes) => bytes,
            Err(err) => encode_error_frame(&err),
        }
    }

    /// Un store con reloj manual, para que los TTL sean deterministas.
    fn store() -> (Arc<ManualClock>, EmberStore) {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(4, clock.clone());
        (clock, store)
    }

    // ------------------------------------------------- T4.1 parseo de comandos

    #[test]
    fn el_nombre_del_comando_no_distingue_mayusculas() {
        let esperado = Command::Get {
            key: Bytes::from_static(b"k"),
        };
        for nombre in ["get", "GET", "Get", "gEt"] {
            let parsed = parse_command(&args(&[nombre, "k"]));
            assert_eq!(parsed.ok(), Some(esperado.clone()), "falla con {nombre}");
        }
    }

    #[test]
    fn parsea_cada_comando_soportado() {
        assert_eq!(
            parse_command(&args(&["PING"])).ok(),
            Some(Command::Ping { message: None })
        );
        assert_eq!(
            parse_command(&args(&["PING", "hola"])).ok(),
            Some(Command::Ping {
                message: Some(Bytes::from_static(b"hola"))
            })
        );
        assert_eq!(
            parse_command(&args(&["GET", "k"])).ok(),
            Some(Command::Get {
                key: Bytes::from_static(b"k")
            })
        );
        assert_eq!(
            parse_command(&args(&["SET", "k", "v"])).ok(),
            Some(Command::Set {
                key: Bytes::from_static(b"k"),
                value: Bytes::from_static(b"v"),
                ttl: None
            })
        );
        assert_eq!(
            parse_command(&args(&["DEL", "a", "b"])).ok(),
            Some(Command::Del {
                keys: vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")]
            })
        );
        assert_eq!(
            parse_command(&args(&["EXISTS", "a"])).ok(),
            Some(Command::Exists {
                keys: vec![Bytes::from_static(b"a")]
            })
        );
        assert_eq!(
            parse_command(&args(&["TTL", "k"])).ok(),
            Some(Command::Ttl {
                key: Bytes::from_static(b"k")
            })
        );
        assert_eq!(
            parse_command(&args(&["PTTL", "k"])).ok(),
            Some(Command::Pttl {
                key: Bytes::from_static(b"k")
            })
        );
        assert_eq!(
            parse_command(&args(&["EXPIRE", "k", "30"])).ok(),
            Some(Command::Expire {
                key: Bytes::from_static(b"k"),
                ttl: Duration::from_secs(30)
            })
        );
        assert_eq!(
            parse_command(&args(&["INCR", "k"])).ok(),
            Some(Command::Incr {
                key: Bytes::from_static(b"k")
            })
        );
        assert_eq!(
            parse_command(&args(&["DECR", "k"])).ok(),
            Some(Command::Decr {
                key: Bytes::from_static(b"k")
            })
        );
    }

    #[test]
    fn un_comando_desconocido_produce_unknown_command() {
        let err = parse_command(&args(&["FOO", "k"]));
        assert!(matches!(
            err,
            Err(EmberError::UnknownCommand { ref command }) if command == "FOO"
        ));
        // El mensaje es el de Redis (RF-02.21).
        assert_eq!(
            encode_error_frame(&EmberError::UnknownCommand {
                command: "FOO".to_string()
            })
            .to_vec(),
            b"-ERR unknown command 'FOO'\r\n".to_vec()
        );
    }

    #[test]
    fn un_array_vacio_produce_error_de_arity() {
        // Sin comando al que atribuir la aridad: no es un PING (RF-01.7).
        assert!(matches!(
            parse_command(&[]),
            Err(EmberError::WrongArity { command: "" })
        ));
    }

    #[test]
    fn la_aridad_incorrecta_produce_error_de_arity() {
        let casos: Vec<(&str, Vec<&str>)> = vec![
            ("GET", vec![]),
            ("GET", vec!["a", "b"]),
            ("SET", vec!["k"]),
            ("SET", vec!["k", "v", "EX"]),
            ("TTL", vec![]),
            ("TTL", vec!["a", "b"]),
            ("PTTL", vec![]),
            ("DEL", vec![]),
            ("EXISTS", vec![]),
            ("EXPIRE", vec!["k"]),
            ("EXPIRE", vec!["k", "10", "extra"]),
            ("INCR", vec![]),
            ("DECR", vec![]),
            ("PING", vec!["a", "b"]),
        ];
        for (nombre, argumentos) in casos {
            let mut elementos = vec![nombre];
            elementos.extend(argumentos.iter().copied());
            let err = parse_command(&args(&elementos));
            assert!(
                matches!(err, Err(EmberError::WrongArity { .. })),
                "falla con {nombre} {argumentos:?}"
            );
        }
    }

    #[test]
    fn un_comando_invalido_no_toca_el_store() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"antes"), None);
        // La aridad y las opciones se validan en el parseo: el store queda intacto.
        assert!(parse_command(&args(&["SET", "k", "despues", "EX", "0"])).is_err());
        assert_eq!(
            store.get(b"k").map(|valor| valor.to_vec()),
            Some(b"antes".to_vec())
        );
    }

    // ----------------------------------------------- T4.3 opciones de SET

    #[test]
    fn set_con_ex_lleva_ttl_en_segundos() {
        assert_eq!(
            parse_command(&args(&["SET", "k", "v", "EX", "30"])).ok(),
            Some(Command::Set {
                key: Bytes::from_static(b"k"),
                value: Bytes::from_static(b"v"),
                ttl: Some(Duration::from_secs(30))
            })
        );
    }

    #[test]
    fn set_con_px_lleva_ttl_en_milisegundos() {
        assert_eq!(
            parse_command(&args(&["SET", "k", "v", "PX", "1500"])).ok(),
            Some(Command::Set {
                key: Bytes::from_static(b"k"),
                value: Bytes::from_static(b"v"),
                ttl: Some(Duration::from_millis(1500))
            })
        );
    }

    #[test]
    fn set_con_ex_y_px_juntos_produce_error_de_sintaxis() {
        assert!(matches!(
            parse_command(&args(&["SET", "k", "v", "EX", "10", "PX", "1000"])),
            Err(EmberError::Syntax)
        ));
    }

    #[test]
    fn set_con_ttl_no_numerico_produce_not_an_integer() {
        assert!(matches!(
            parse_command(&args(&["SET", "k", "v", "EX", "abc"])),
            Err(EmberError::NotAnInteger)
        ));
    }

    #[test]
    fn set_con_ttl_no_positivo_produce_invalid_expire_time() {
        for valor in ["0", "-1"] {
            assert!(matches!(
                parse_command(&args(&["SET", "k", "v", "EX", valor])),
                Err(EmberError::InvalidExpireTime { command: "SET" })
            ));
        }
    }

    #[test]
    fn set_con_opcion_desconocida_produce_error_de_sintaxis() {
        assert!(matches!(
            parse_command(&args(&["SET", "k", "v", "XX", "10"])),
            Err(EmberError::Syntax)
        ));
    }

    #[test]
    fn set_con_argumentos_de_mas_produce_error_de_arity() {
        assert!(matches!(
            parse_command(&args(&["SET", "k", "v", "EX", "10", "extra"])),
            Err(EmberError::WrongArity { command: "SET" })
        ));
    }

    #[test]
    fn un_set_con_ttl_invalido_no_modifica_la_clave() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"antes"), None);
        assert!(parse_command(&args(&["SET", "k", "despues", "EX", "0"])).is_err());
        assert_eq!(
            store.get(b"k").map(|valor| valor.to_vec()),
            Some(b"antes".to_vec())
        );
    }

    // --------------------------------------------- T4.5 ejecucion de comandos

    #[test]
    fn ping_responde_pong() {
        let (_clock, store) = store();
        assert_eq!(frame(&["PING"], &store).to_vec(), b"+PONG\r\n".to_vec());
    }

    #[test]
    fn ping_con_mensaje_devuelve_el_mensaje() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["PING", "hola"], &store).to_vec(),
            b"$4\r\nhola\r\n".to_vec()
        );
    }

    #[test]
    fn get_devuelve_el_valor() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"valor"), None);
        assert_eq!(
            frame(&["GET", "k"], &store).to_vec(),
            b"$5\r\nvalor\r\n".to_vec()
        );
    }

    #[test]
    fn get_de_una_clave_inexistente_devuelve_bulk_nil() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["GET", "no-existe"], &store).to_vec(),
            b"$-1\r\n".to_vec()
        );
    }

    #[test]
    fn set_responde_ok() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["SET", "k", "v"], &store).to_vec(),
            b"+OK\r\n".to_vec()
        );
        assert_eq!(
            store.get(b"k").map(|valor| valor.to_vec()),
            Some(b"v".to_vec())
        );
    }

    #[test]
    fn set_sin_opciones_elimina_el_ttl_previo() {
        let (clock, store) = store();
        store.set(
            Bytes::from_static(b"k"),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        assert_eq!(
            frame(&["SET", "k", "v"], &store).to_vec(),
            b"+OK\r\n".to_vec()
        );
        // La clave ya no expira (RF-02.8).
        clock.advance(Duration::from_secs(120));
        assert_eq!(frame(&["TTL", "k"], &store).to_vec(), b":-1\r\n".to_vec());
    }

    #[test]
    fn del_responde_la_cantidad_eliminada() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"a"), Bytes::from_static(b"1"), None);
        store.set(Bytes::from_static(b"b"), Bytes::from_static(b"2"), None);
        assert_eq!(
            frame(&["DEL", "a", "b"], &store).to_vec(),
            b":2\r\n".to_vec()
        );
        assert_eq!(frame(&["DEL", "a"], &store).to_vec(), b":0\r\n".to_vec());
    }

    #[test]
    fn exists_responde_la_cantidad_de_claves() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"a"), Bytes::from_static(b"1"), None);
        assert_eq!(
            frame(&["EXISTS", "a", "b"], &store).to_vec(),
            b":1\r\n".to_vec()
        );
    }

    #[test]
    fn ttl_responde_los_segundos_redondeados() {
        let (clock, store) = store();
        store.set(
            Bytes::from_static(b"k"),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        clock.advance(Duration::from_millis(10_500));
        // Quedan 49.5 s: Redis redondea a 50 (RF-04.10).
        assert_eq!(frame(&["TTL", "k"], &store).to_vec(), b":50\r\n".to_vec());
    }

    #[test]
    fn ttl_de_una_clave_sin_ttl_responde_menos_uno() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert_eq!(frame(&["TTL", "k"], &store).to_vec(), b":-1\r\n".to_vec());
    }

    #[test]
    fn ttl_de_una_clave_inexistente_responde_menos_dos() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["TTL", "no-existe"], &store).to_vec(),
            b":-2\r\n".to_vec()
        );
    }

    #[test]
    fn pttl_responde_los_milisegundos() {
        let (clock, store) = store();
        store.set(
            Bytes::from_static(b"k"),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        clock.advance(Duration::from_millis(10_000));
        assert_eq!(
            frame(&["PTTL", "k"], &store).to_vec(),
            b":50000\r\n".to_vec()
        );
    }

    #[test]
    fn pttl_repite_los_sentinelas_de_ttl() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert_eq!(frame(&["PTTL", "k"], &store).to_vec(), b":-1\r\n".to_vec());
        assert_eq!(
            frame(&["PTTL", "no-existe"], &store).to_vec(),
            b":-2\r\n".to_vec()
        );
    }

    #[test]
    fn expire_responde_uno_sobre_una_clave_existente() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert_eq!(
            frame(&["EXPIRE", "k", "30"], &store).to_vec(),
            b":1\r\n".to_vec()
        );
    }

    #[test]
    fn expire_responde_cero_sobre_una_clave_inexistente() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["EXPIRE", "no-existe", "30"], &store).to_vec(),
            b":0\r\n".to_vec()
        );
    }

    #[test]
    fn expire_con_ttl_no_positivo_borra_la_clave() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert_eq!(
            frame(&["EXPIRE", "k", "0"], &store).to_vec(),
            b":1\r\n".to_vec()
        );
        assert!(store.get(b"k").is_none());
    }

    #[test]
    fn incr_responde_el_nuevo_valor() {
        let (_clock, store) = store();
        assert_eq!(frame(&["INCR", "k"], &store).to_vec(), b":1\r\n".to_vec());
        assert_eq!(frame(&["INCR", "k"], &store).to_vec(), b":2\r\n".to_vec());
    }

    #[test]
    fn decr_responde_el_nuevo_valor() {
        let (_clock, store) = store();
        assert_eq!(frame(&["DECR", "k"], &store).to_vec(), b":-1\r\n".to_vec());
    }

    #[test]
    fn incr_sobre_un_valor_no_entero_produce_el_error_de_redis() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"abc"), None);
        assert_eq!(
            frame(&["INCR", "k"], &store).to_vec(),
            b"-ERR value is not an integer or out of range\r\n".to_vec()
        );
    }

    #[test]
    fn incr_con_overflow_produce_el_error_de_redis() {
        let (_clock, store) = store();
        store.set(
            Bytes::from_static(b"k"),
            Bytes::from_static(b"9223372036854775807"),
            None,
        );
        assert_eq!(
            frame(&["INCR", "k"], &store).to_vec(),
            b"-ERR increment or decrement would overflow\r\n".to_vec()
        );
    }

    #[test]
    fn decr_sobre_un_valor_no_entero_produce_el_error_de_redis() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"abc"), None);
        assert_eq!(
            frame(&["DECR", "k"], &store).to_vec(),
            b"-ERR value is not an integer or out of range\r\n".to_vec()
        );
    }

    #[test]
    fn execute_command_propaga_el_error_del_store() -> Result<(), EmberError> {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"abc"), None);
        let cmd = parse_command(&args(&["INCR", "k"]))?;
        assert!(matches!(
            execute_command(&cmd, &store),
            Err(EmberError::NotAnInteger)
        ));
        Ok(())
    }
}
