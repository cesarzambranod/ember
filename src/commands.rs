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
use crate::pattern::Pattern;
use crate::protocol::{
    encode_array, encode_bulk, encode_bulk_array, encode_bulk_nil, encode_bulk_strings,
    encode_error, encode_error_con_codigo, encode_integer, encode_simple_string,
};
use crate::store::{EmberStore, Lectura, SetOptions, Ttl, TtlAbsoluto};

/// Cantidad de claves que trae un lote de `SCAN` si no se pide otra.
///
/// Es el default de Redis: `COUNT` es una pista, no una garantia (RF-09.3).
const DEFAULT_SCAN_COUNT: usize = 10;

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
    /// `SET <clave> <valor> [EX <segundos> | PX <milisegundos>] [NX | XX] [KEEPTTL]`.
    Set {
        /// Clave a escribir.
        key: Bytes,
        /// Valor a almacenar.
        value: Bytes,
        /// TTL opcional; `None` quita el TTL previo (RF-02.8).
        ttl: Option<Duration>,
        /// Opciones `NX`, `XX` y `KEEPTTL` (RF-02.25).
        options: SetOptions,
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
    /// `PERSIST <clave>`.
    Persist {
        /// Clave a la que quitarle el TTL.
        key: Bytes,
    },
    /// `TYPE <clave>`.
    Type {
        /// Clave a consultar.
        key: Bytes,
    },
    /// `DBSIZE`.
    DbSize,
    /// `FLUSHDB`.
    FlushDb,
    /// `INCRBY <clave> <delta>`.
    IncrBy {
        /// Clave del contador.
        key: Bytes,
        /// Delta a sumar.
        delta: i64,
    },
    /// `DECRBY <clave> <delta>`.
    DecrBy {
        /// Clave del contador.
        key: Bytes,
        /// Delta a restar.
        delta: i64,
    },
    /// `MGET <clave> [<clave> ...]`.
    MGet {
        /// Claves a leer.
        keys: Vec<Bytes>,
    },
    /// `MSET <clave> <valor> [<clave> <valor> ...]`.
    MSet {
        /// Pares clave-valor a escribir.
        pares: Vec<(Bytes, Bytes)>,
    },
    /// `SCAN <cursor> [MATCH <patrón>] [COUNT <n>]`.
    Scan {
        /// Cursor de la iteración; es opaco para el cliente (RF-09.2).
        cursor: u64,
        /// Patrón opcional que filtra el lote (RF-09.4).
        pattern: Option<Pattern>,
        /// Cantidad máxima de claves del lote (RF-09.3).
        count: usize,
    },
    /// `KEYS <patrón>`.
    Keys {
        /// Patrón que filtran las claves (RF-09.5).
        pattern: Pattern,
    },
    /// `APPEND <clave> <valor>`.
    Append {
        /// Clave a la que concatenar.
        key: Bytes,
        /// Valor a concatenar al final.
        value: Bytes,
    },
    /// `STRLEN <clave>`.
    StrLen {
        /// Clave a medir.
        key: Bytes,
    },
    /// `GETRANGE <clave> <inicio> <fin>`.
    GetRange {
        /// Clave a leer.
        key: Bytes,
        /// Indice inicial; los negativos cuentan desde el final.
        start: i64,
        /// Indice final; los negativos cuentan desde el final.
        end: i64,
    },
    /// `SETRANGE <clave> <offset> <valor>`.
    SetRange {
        /// Clave a escribir.
        key: Bytes,
        /// Offset de escritura; nunca negativo.
        offset: u64,
        /// Valor a escribir.
        value: Bytes,
    },
    /// `GETSET <clave> <valor>`.
    GetSet {
        /// Clave a leer y escribir.
        key: Bytes,
        /// Valor nuevo.
        value: Bytes,
    },
    /// `GETDEL <clave>`.
    GetDel {
        /// Clave a leer y borrar.
        key: Bytes,
    },
    /// `GETEX <clave> [EX <segundos> | PX <milisegundos> | PERSIST]`.
    GetEx {
        /// Clave a leer.
        key: Bytes,
        /// TTL a fijar; `None` si la opcion no lo cambia.
        ttl: Option<Duration>,
        /// `PERSIST`: quitar el TTL.
        persist: bool,
    },
    /// `COPY <origen> <destino> [REPLACE]`.
    Copy {
        /// Clave de origen.
        source: Bytes,
        /// Clave de destino.
        destination: Bytes,
        /// `REPLACE`: sobrescribir el destino.
        replace: bool,
    },
    /// `RENAME <origen> <destino>`.
    Rename {
        /// Clave de origen.
        source: Bytes,
        /// Clave de destino.
        destination: Bytes,
    },
    /// `RENAMENX <origen> <destino>`.
    RenameNx {
        /// Clave de origen.
        source: Bytes,
        /// Clave de destino.
        destination: Bytes,
    },
    /// `EXPIREAT <clave> <segundos-unix>`.
    ExpireAt {
        /// Clave a expirar.
        key: Bytes,
        /// Instante de expiracion en segundos Unix.
        unix_seconds: i64,
    },
    /// `PEXPIREAT <clave> <milisegundos-unix>`.
    PExpireAt {
        /// Clave a expirar.
        key: Bytes,
        /// Instante de expiracion en milisegundos Unix.
        unix_millis: i64,
    },
    /// `PEXPIRE <clave> <milisegundos>`.
    PExpire {
        /// Clave a expirar.
        key: Bytes,
        /// TTL relativo en milisegundos.
        ttl: Duration,
    },
    /// `EXPIRETIME <clave>`.
    ExpireTime {
        /// Clave a consultar.
        key: Bytes,
    },
    /// `PEXPIRETIME <clave>`.
    PExpireTime {
        /// Clave a consultar.
        key: Bytes,
    },
    /// `HSET <clave> <campo> <valor> [<campo> <valor> ...]`.
    HSet {
        /// Clave del hash.
        key: Bytes,
        /// Pares campo-valor a escribir.
        pares: Vec<(Bytes, Bytes)>,
    },
    /// `HSETNX <clave> <campo> <valor>`.
    HSetNx {
        /// Clave del hash.
        key: Bytes,
        /// Campo a escribir.
        campo: Bytes,
        /// Valor del campo.
        valor: Bytes,
    },
    /// `HGET <clave> <campo>`.
    HGet {
        /// Clave del hash.
        key: Bytes,
        /// Campo a leer.
        campo: Bytes,
    },
    /// `HMGET <clave> <campo> [<campo> ...]`.
    HMGet {
        /// Clave del hash.
        key: Bytes,
        /// Campos a leer, en el orden pedido.
        campos: Vec<Bytes>,
    },
    /// `HDEL <clave> <campo> [<campo> ...]`.
    HDel {
        /// Clave del hash.
        key: Bytes,
        /// Campos a borrar.
        campos: Vec<Bytes>,
    },
    /// `HEXISTS <clave> <campo>`.
    HExists {
        /// Clave del hash.
        key: Bytes,
        /// Campo a consultar.
        campo: Bytes,
    },
    /// `HLEN <clave>`.
    HLen {
        /// Clave del hash.
        key: Bytes,
    },
    /// `HSTRLEN <clave> <campo>`.
    HStrLen {
        /// Clave del hash.
        key: Bytes,
        /// Campo a medir.
        campo: Bytes,
    },
    /// `HKEYS <clave>`.
    HKeys {
        /// Clave del hash.
        key: Bytes,
    },
    /// `HVALS <clave>`.
    HVals {
        /// Clave del hash.
        key: Bytes,
    },
    /// `HGETALL <clave>`.
    HGetAll {
        /// Clave del hash.
        key: Bytes,
    },
    /// `HMSET <clave> <campo> <valor> [<campo> <valor> ...]`.
    HMSet {
        /// Clave del hash.
        key: Bytes,
        /// Pares campo-valor a escribir.
        pares: Vec<(Bytes, Bytes)>,
    },
    /// `HINCRBY <clave> <campo> <delta>`.
    HIncrBy {
        /// Clave del hash.
        key: Bytes,
        /// Campo del contador.
        campo: Bytes,
        /// Delta a sumar.
        delta: i64,
    },
    /// `HSCAN <clave> <cursor> [MATCH <patrón>] [COUNT <n>]`.
    HScan {
        /// Clave del hash.
        key: Bytes,
        /// Cursor de la iteración; es opaco para el cliente (RF-02.58).
        cursor: u64,
        /// Patrón opcional que filtra el lote.
        pattern: Option<Pattern>,
        /// Cantidad máxima de campos del lote.
        count: usize,
    },
    /// `RANDOMKEY`.
    RandomKey,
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

    if nombre.eq_ignore_ascii_case("PERSIST") {
        return match argumentos.len() {
            1 => Ok(Command::Persist {
                key: argumentos[0].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "PERSIST" }),
        };
    }

    if nombre.eq_ignore_ascii_case("TYPE") {
        return match argumentos.len() {
            1 => Ok(Command::Type {
                key: argumentos[0].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "TYPE" }),
        };
    }

    if nombre.eq_ignore_ascii_case("DBSIZE") {
        return match argumentos.len() {
            0 => Ok(Command::DbSize),
            _ => Err(EmberError::WrongArity { command: "DBSIZE" }),
        };
    }

    if nombre.eq_ignore_ascii_case("FLUSHDB") {
        return match argumentos.len() {
            0 => Ok(Command::FlushDb),
            _ => Err(EmberError::WrongArity { command: "FLUSHDB" }),
        };
    }

    if nombre.eq_ignore_ascii_case("INCRBY") {
        return match argumentos.len() {
            2 => Ok(Command::IncrBy {
                key: argumentos[0].clone(),
                delta: parse_delta(&argumentos[1])?,
            }),
            _ => Err(EmberError::WrongArity { command: "INCRBY" }),
        };
    }

    if nombre.eq_ignore_ascii_case("DECRBY") {
        return match argumentos.len() {
            2 => Ok(Command::DecrBy {
                key: argumentos[0].clone(),
                delta: parse_delta(&argumentos[1])?,
            }),
            _ => Err(EmberError::WrongArity { command: "DECRBY" }),
        };
    }

    if nombre.eq_ignore_ascii_case("MGET") {
        return match argumentos.len() {
            0 => Err(EmberError::WrongArity { command: "MGET" }),
            _ => Ok(Command::MGet {
                keys: argumentos.to_vec(),
            }),
        };
    }

    if nombre.eq_ignore_ascii_case("MSET") {
        // La cantidad de argumentos tiene que ser par y mayor que cero.
        if argumentos.len() < 2 || argumentos.len() % 2 != 0 {
            return Err(EmberError::WrongArity { command: "MSET" });
        }
        let pares = argumentos
            .chunks(2)
            .map(|par| (par[0].clone(), par[1].clone()))
            .collect();
        return Ok(Command::MSet { pares });
    }

    if nombre.eq_ignore_ascii_case("SCAN") {
        return parse_scan(argumentos);
    }

    if nombre.eq_ignore_ascii_case("KEYS") {
        return match argumentos.len() {
            1 => Ok(Command::Keys {
                pattern: Pattern::new(&argumentos[0]),
            }),
            _ => Err(EmberError::WrongArity { command: "KEYS" }),
        };
    }

    if nombre.eq_ignore_ascii_case("RANDOMKEY") {
        return match argumentos.len() {
            0 => Ok(Command::RandomKey),
            _ => Err(EmberError::WrongArity {
                command: "RANDOMKEY",
            }),
        };
    }

    if nombre.eq_ignore_ascii_case("APPEND") {
        return match argumentos.len() {
            2 => Ok(Command::Append {
                key: argumentos[0].clone(),
                value: argumentos[1].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "APPEND" }),
        };
    }

    if nombre.eq_ignore_ascii_case("STRLEN") {
        return match argumentos.len() {
            1 => Ok(Command::StrLen {
                key: argumentos[0].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "STRLEN" }),
        };
    }

    if nombre.eq_ignore_ascii_case("GETRANGE") {
        return match argumentos.len() {
            3 => Ok(Command::GetRange {
                key: argumentos[0].clone(),
                start: parse_indice(&argumentos[1])?,
                end: parse_indice(&argumentos[2])?,
            }),
            _ => Err(EmberError::WrongArity {
                command: "GETRANGE",
            }),
        };
    }

    if nombre.eq_ignore_ascii_case("SETRANGE") {
        return match argumentos.len() {
            3 => Ok(Command::SetRange {
                key: argumentos[0].clone(),
                offset: parse_offset(&argumentos[1])?,
                value: argumentos[2].clone(),
            }),
            _ => Err(EmberError::WrongArity {
                command: "SETRANGE",
            }),
        };
    }

    if nombre.eq_ignore_ascii_case("GETSET") {
        return match argumentos.len() {
            2 => Ok(Command::GetSet {
                key: argumentos[0].clone(),
                value: argumentos[1].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "GETSET" }),
        };
    }

    if nombre.eq_ignore_ascii_case("GETDEL") {
        return match argumentos.len() {
            1 => Ok(Command::GetDel {
                key: argumentos[0].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "GETDEL" }),
        };
    }

    if nombre.eq_ignore_ascii_case("GETEX") {
        return parse_getex(argumentos);
    }

    if nombre.eq_ignore_ascii_case("COPY") {
        return parse_copy(argumentos);
    }

    if nombre.eq_ignore_ascii_case("RENAME") {
        return match argumentos.len() {
            2 => Ok(Command::Rename {
                source: argumentos[0].clone(),
                destination: argumentos[1].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "RENAME" }),
        };
    }

    if nombre.eq_ignore_ascii_case("RENAMENX") {
        return match argumentos.len() {
            2 => Ok(Command::RenameNx {
                source: argumentos[0].clone(),
                destination: argumentos[1].clone(),
            }),
            _ => Err(EmberError::WrongArity {
                command: "RENAMENX",
            }),
        };
    }

    if nombre.eq_ignore_ascii_case("EXPIREAT") {
        return match argumentos.len() {
            2 => Ok(Command::ExpireAt {
                key: argumentos[0].clone(),
                unix_seconds: parse_indice(&argumentos[1])?,
            }),
            _ => Err(EmberError::WrongArity {
                command: "EXPIREAT",
            }),
        };
    }

    if nombre.eq_ignore_ascii_case("PEXPIREAT") {
        return match argumentos.len() {
            2 => Ok(Command::PExpireAt {
                key: argumentos[0].clone(),
                unix_millis: parse_indice(&argumentos[1])?,
            }),
            _ => Err(EmberError::WrongArity {
                command: "PEXPIREAT",
            }),
        };
    }

    if nombre.eq_ignore_ascii_case("PEXPIRE") {
        return match argumentos.len() {
            2 => {
                let milisegundos = parse_indice(&argumentos[1])?;
                // Un plazo <= 0 borra la clave, como en EXPIRE (RF-02.45).
                let ttl = Duration::from_millis(u64::try_from(milisegundos).unwrap_or(0));
                Ok(Command::PExpire {
                    key: argumentos[0].clone(),
                    ttl,
                })
            }
            _ => Err(EmberError::WrongArity { command: "PEXPIRE" }),
        };
    }

    if nombre.eq_ignore_ascii_case("EXPIRETIME") {
        return match argumentos.len() {
            1 => Ok(Command::ExpireTime {
                key: argumentos[0].clone(),
            }),
            _ => Err(EmberError::WrongArity {
                command: "EXPIRETIME",
            }),
        };
    }

    if nombre.eq_ignore_ascii_case("PEXPIRETIME") {
        return match argumentos.len() {
            1 => Ok(Command::PExpireTime {
                key: argumentos[0].clone(),
            }),
            _ => Err(EmberError::WrongArity {
                command: "PEXPIRETIME",
            }),
        };
    }

    if nombre.eq_ignore_ascii_case("HSET") {
        return match argumentos.len() {
            0 | 1 => Err(EmberError::WrongArity { command: "HSET" }),
            _ => Ok(Command::HSet {
                key: argumentos[0].clone(),
                pares: parse_pares_hash(&argumentos[1..], "HSET")?,
            }),
        };
    }

    if nombre.eq_ignore_ascii_case("HMSET") {
        return match argumentos.len() {
            0 | 1 => Err(EmberError::WrongArity { command: "HMSET" }),
            _ => Ok(Command::HMSet {
                key: argumentos[0].clone(),
                pares: parse_pares_hash(&argumentos[1..], "HMSET")?,
            }),
        };
    }

    if nombre.eq_ignore_ascii_case("HSETNX") {
        return match argumentos.len() {
            3 => Ok(Command::HSetNx {
                key: argumentos[0].clone(),
                campo: argumentos[1].clone(),
                valor: argumentos[2].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "HSETNX" }),
        };
    }

    if nombre.eq_ignore_ascii_case("HGET") {
        return match argumentos.len() {
            2 => Ok(Command::HGet {
                key: argumentos[0].clone(),
                campo: argumentos[1].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "HGET" }),
        };
    }

    if nombre.eq_ignore_ascii_case("HMGET") {
        return match argumentos.len() {
            0 => Err(EmberError::WrongArity { command: "HMGET" }),
            _ => Ok(Command::HMGet {
                key: argumentos[0].clone(),
                campos: argumentos[1..].to_vec(),
            }),
        };
    }

    if nombre.eq_ignore_ascii_case("HDEL") {
        return match argumentos.len() {
            0 => Err(EmberError::WrongArity { command: "HDEL" }),
            _ => Ok(Command::HDel {
                key: argumentos[0].clone(),
                campos: argumentos[1..].to_vec(),
            }),
        };
    }

    if nombre.eq_ignore_ascii_case("HEXISTS") {
        return match argumentos.len() {
            2 => Ok(Command::HExists {
                key: argumentos[0].clone(),
                campo: argumentos[1].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "HEXISTS" }),
        };
    }

    if nombre.eq_ignore_ascii_case("HLEN") {
        return match argumentos.len() {
            1 => Ok(Command::HLen {
                key: argumentos[0].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "HLEN" }),
        };
    }

    if nombre.eq_ignore_ascii_case("HSTRLEN") {
        return match argumentos.len() {
            2 => Ok(Command::HStrLen {
                key: argumentos[0].clone(),
                campo: argumentos[1].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "HSTRLEN" }),
        };
    }

    if nombre.eq_ignore_ascii_case("HKEYS") {
        return match argumentos.len() {
            1 => Ok(Command::HKeys {
                key: argumentos[0].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "HKEYS" }),
        };
    }

    if nombre.eq_ignore_ascii_case("HVALS") {
        return match argumentos.len() {
            1 => Ok(Command::HVals {
                key: argumentos[0].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "HVALS" }),
        };
    }

    if nombre.eq_ignore_ascii_case("HGETALL") {
        return match argumentos.len() {
            1 => Ok(Command::HGetAll {
                key: argumentos[0].clone(),
            }),
            _ => Err(EmberError::WrongArity { command: "HGETALL" }),
        };
    }

    if nombre.eq_ignore_ascii_case("HINCRBY") {
        return match argumentos.len() {
            3 => Ok(Command::HIncrBy {
                key: argumentos[0].clone(),
                campo: argumentos[1].clone(),
                delta: parse_delta(&argumentos[2])?,
            }),
            _ => Err(EmberError::WrongArity { command: "HINCRBY" }),
        };
    }

    if nombre.eq_ignore_ascii_case("HSCAN") {
        return parse_hscan(argumentos);
    }

    Err(EmberError::UnknownCommand {
        command: nombre.to_string(),
    })
}

/// Parsea `SCAN <cursor> [MATCH <patrón>] [COUNT <n>]`.
///
/// `MATCH` y `COUNT` pueden venir en cualquier orden, pero cada uno una sola
/// vez. Un cursor que no es un entero decimal es un error de Redis
/// (`invalid cursor`) y un `COUNT` no positivo también (`COUNT must be > 0`)
/// (RF-09.3, RF-09.11).
fn parse_scan(argumentos: &[Bytes]) -> Result<Command, EmberError> {
    let Some(cursor) = argumentos.first() else {
        return Err(EmberError::WrongArity { command: "SCAN" });
    };
    let cursor = parse_cursor(cursor)?;

    let mut patron: Option<Pattern> = None;
    let mut count: Option<usize> = None;
    let mut indice = 1;
    while indice < argumentos.len() {
        if argumentos[indice].eq_ignore_ascii_case(b"MATCH") {
            let valor = argumentos.get(indice + 1).ok_or(EmberError::Syntax)?;
            patron = Some(Pattern::new(valor));
            indice += 2;
        } else if argumentos[indice].eq_ignore_ascii_case(b"COUNT") {
            let valor = argumentos.get(indice + 1).ok_or(EmberError::Syntax)?;
            count = Some(parse_count_scan(valor)?);
            indice += 2;
        } else {
            return Err(EmberError::Syntax);
        }
    }

    Ok(Command::Scan {
        cursor,
        pattern: patron,
        count: count.unwrap_or(DEFAULT_SCAN_COUNT),
    })
}

/// Parsea el cursor de `SCAN`, que es un entero decimal.
fn parse_cursor(valor: &[u8]) -> Result<u64, EmberError> {
    let texto = std::str::from_utf8(valor).map_err(|_| EmberError::InvalidCursor)?;
    texto.parse::<u64>().map_err(|_| EmberError::InvalidCursor)
}

/// Parsea el `COUNT` de `SCAN`.
///
/// Un valor no numérico es un error de sintaxis y uno no positivo es el
/// `COUNT must be > 0` de Redis (RF-09.3).
fn parse_count_scan(valor: &[u8]) -> Result<usize, EmberError> {
    let texto = std::str::from_utf8(valor).map_err(|_| EmberError::Syntax)?;
    let numero = texto.parse::<i64>().map_err(|_| EmberError::Syntax)?;
    if numero <= 0 {
        return Err(EmberError::InvalidCount);
    }
    Ok(usize::try_from(numero).unwrap_or(usize::MAX))
}

/// Parsea `SET <clave> <valor> [EX <segundos> | PX <milisegundos>]`.
///
/// La validación de las opciones ocurre **antes** de tocar el store: un TTL
/// inválido o un error de sintaxis no deja la clave modificada (RF-02.5,
/// RF-02.6, RF-02.7, RF-02.24).
fn parse_set(argumentos: &[Bytes]) -> Result<Command, EmberError> {
    if argumentos.len() < 2 {
        return Err(EmberError::WrongArity { command: "SET" });
    }
    let key = argumentos[0].clone();
    let value = argumentos[1].clone();
    let mut ttl: Option<Duration> = None;
    let mut options = SetOptions::default();
    let mut indice = 2;
    while indice < argumentos.len() {
        let opcion = std::str::from_utf8(&argumentos[indice]).map_err(|_| EmberError::Syntax)?;
        if opcion.eq_ignore_ascii_case("EX") || opcion.eq_ignore_ascii_case("PX") {
            // EX y PX juntos: error de sintaxis (RF-02.7).
            if ttl.is_some() {
                return Err(EmberError::Syntax);
            }
            let valor = argumentos.get(indice + 1).ok_or(EmberError::Syntax)?;
            let cantidad = parse_set_ttl(valor)?;
            ttl = Some(if opcion.eq_ignore_ascii_case("EX") {
                Duration::from_secs(cantidad)
            } else {
                Duration::from_millis(cantidad)
            });
            indice += 2;
            continue;
        }
        if opcion.eq_ignore_ascii_case("NX") {
            options.nx = true;
        } else if opcion.eq_ignore_ascii_case("XX") {
            options.xx = true;
        } else if opcion.eq_ignore_ascii_case("KEEPTTL") {
            options.keep_ttl = true;
        } else {
            return Err(EmberError::Syntax);
        }
        indice += 1;
    }
    // NX y XX juntos: error de sintaxis (RF-02.25).
    if options.nx && options.xx {
        return Err(EmberError::Syntax);
    }
    Ok(Command::Set {
        key,
        value,
        ttl,
        options,
    })
}

/// Parsea el delta de `INCRBY`/`DECRBY`: un entero `i64`.
///
/// Un valor no numerico produce el error de Redis (`NotAnInteger`).
fn parse_delta(valor: &[u8]) -> Result<i64, EmberError> {
    std::str::from_utf8(valor)
        .ok()
        .and_then(|texto| texto.parse::<i64>().ok())
        .ok_or(EmberError::NotAnInteger)
}

/// Parsea el TTL de las opciones de `SET`: un entero >= 1.
///
/// Un valor no numérico produce el error de Redis (`NotAnInteger`) y un valor
/// <= 0 produce "invalid expire time" (`InvalidExpireTime`) (RF-02.5, RF-02.6).
fn parse_set_ttl(valor: &[u8]) -> Result<u64, EmberError> {
    parse_ttl_positivo(valor, "SET")
}

/// Parsea un TTL de las opciones de expiracion: un entero >= 1.
///
/// El nombre del comando aparece en el mensaje de Redis (`invalid expire time
/// in 'GETEX' command`).
fn parse_ttl_positivo(valor: &[u8], comando: &'static str) -> Result<u64, EmberError> {
    let numero = std::str::from_utf8(valor)
        .ok()
        .and_then(|texto| texto.parse::<i64>().ok())
        .ok_or(EmberError::NotAnInteger)?;
    if numero < 1 {
        return Err(EmberError::InvalidExpireTime { command: comando });
    }
    u64::try_from(numero).map_err(|_| EmberError::InvalidExpireTime { command: comando })
}
/// Parsea los pares campo-valor de `HSET` y `HMSET`.
///
/// La cantidad de argumentos tiene que ser par y mayor que cero (RF-02.49,
/// RF-02.56).
fn parse_pares_hash(
    argumentos: &[Bytes],
    comando: &'static str,
) -> Result<Vec<(Bytes, Bytes)>, EmberError> {
    if argumentos.is_empty() || argumentos.len() % 2 != 0 {
        return Err(EmberError::WrongArity { command: comando });
    }
    Ok(argumentos
        .chunks(2)
        .map(|par| (par[0].clone(), par[1].clone()))
        .collect())
}

/// Parsea `HSCAN <clave> <cursor> [MATCH <patrón>] [COUNT <n>]`.
///
/// El cursor es un entero decimal opaco (RF-02.58).
fn parse_hscan(argumentos: &[Bytes]) -> Result<Command, EmberError> {
    let Some((clave, resto)) = argumentos.split_first() else {
        return Err(EmberError::WrongArity { command: "HSCAN" });
    };
    let Some(cursor) = resto.first() else {
        return Err(EmberError::WrongArity { command: "HSCAN" });
    };
    let cursor = parse_cursor(cursor)?;
    let mut patron: Option<Pattern> = None;
    let mut count: Option<usize> = None;
    let mut indice = 1;
    while indice < resto.len() {
        if resto[indice].eq_ignore_ascii_case(b"MATCH") {
            let valor = resto.get(indice + 1).ok_or(EmberError::Syntax)?;
            patron = Some(Pattern::new(valor));
            indice += 2;
        } else if resto[indice].eq_ignore_ascii_case(b"COUNT") {
            let valor = resto.get(indice + 1).ok_or(EmberError::Syntax)?;
            count = Some(parse_count_scan(valor)?);
            indice += 2;
        } else {
            return Err(EmberError::Syntax);
        }
    }
    Ok(Command::HScan {
        key: clave.clone(),
        cursor,
        pattern: patron,
        count: count.unwrap_or(DEFAULT_SCAN_COUNT),
    })
}

/// Aplana los pares campo-valor en un vector alternado.
///
/// `HGETALL` y `HSCAN` devuelven un array plano, como en Redis (RF-02.54).
fn plano(pares: Vec<(Bytes, Bytes)>) -> Vec<Bytes> {
    let mut salida = Vec::with_capacity(pares.len() * 2);
    for (campo, valor) in pares {
        salida.push(campo);
        salida.push(valor);
    }
    salida
}

/// Parsea un indice de `GETRANGE`, `SETRANGE` o de un TTL absoluto.
///
/// Un valor no numerico es el error de Redis (`NotAnInteger`).
fn parse_indice(valor: &[u8]) -> Result<i64, EmberError> {
    std::str::from_utf8(valor)
        .ok()
        .and_then(|texto| texto.parse::<i64>().ok())
        .ok_or(EmberError::NotAnInteger)
}

/// Parsea el offset de `SETRANGE`.
///
/// Un offset negativo es el error de Redis (`offset is out of range`) y uno no
/// numerico es `NotAnInteger` (RF-02.37).
fn parse_offset(valor: &[u8]) -> Result<u64, EmberError> {
    let offset = parse_indice(valor)?;
    if offset < 0 {
        return Err(EmberError::OffsetOutOfRange);
    }
    Ok(u64::try_from(offset).unwrap_or(u64::MAX))
}

/// Parsea `GETEX <clave> [EX <segundos> | PX <milisegundos> | PERSIST]`.
///
/// `EX` y `PX` juntos, una opcion desconocida o una opcion sin valor son
/// errores de sintaxis; un plazo <= 0 es el "invalid expire time" de Redis
/// (RF-02.40).
fn parse_getex(argumentos: &[Bytes]) -> Result<Command, EmberError> {
    let Some((key, resto)) = argumentos.split_first() else {
        return Err(EmberError::WrongArity { command: "GETEX" });
    };
    let mut ttl: Option<Duration> = None;
    let mut persist = false;
    let mut indice = 0;
    while indice < resto.len() {
        let opcion = std::str::from_utf8(&resto[indice]).map_err(|_| EmberError::Syntax)?;
        if opcion.eq_ignore_ascii_case("PERSIST") {
            if persist {
                return Err(EmberError::Syntax);
            }
            persist = true;
            indice += 1;
            continue;
        }
        if opcion.eq_ignore_ascii_case("EX") || opcion.eq_ignore_ascii_case("PX") {
            // EX y PX juntos: error de sintaxis.
            if ttl.is_some() {
                return Err(EmberError::Syntax);
            }
            let valor = resto.get(indice + 1).ok_or(EmberError::Syntax)?;
            let cantidad = parse_ttl_positivo(valor, "GETEX")?;
            ttl = Some(if opcion.eq_ignore_ascii_case("EX") {
                Duration::from_secs(cantidad)
            } else {
                Duration::from_millis(cantidad)
            });
            indice += 2;
            continue;
        }
        return Err(EmberError::Syntax);
    }
    Ok(Command::GetEx {
        key: key.clone(),
        ttl,
        persist,
    })
}

/// Parsea `COPY <origen> <destino> [REPLACE]`.
///
/// Una opcion que no sea `REPLACE` es un error de sintaxis (RF-02.41).
fn parse_copy(argumentos: &[Bytes]) -> Result<Command, EmberError> {
    match argumentos.len() {
        2 => Ok(Command::Copy {
            source: argumentos[0].clone(),
            destination: argumentos[1].clone(),
            replace: false,
        }),
        3 => {
            let opcion = std::str::from_utf8(&argumentos[2]).map_err(|_| EmberError::Syntax)?;
            if !opcion.eq_ignore_ascii_case("REPLACE") {
                return Err(EmberError::Syntax);
            }
            Ok(Command::Copy {
                source: argumentos[0].clone(),
                destination: argumentos[1].clone(),
                replace: true,
            })
        }
        _ => Err(EmberError::WrongArity { command: "COPY" }),
    }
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
        Command::Get { key } => match store.leer(key) {
            Lectura::Ausente => encode_bulk_nil(),
            Lectura::Texto(valor) => encode_bulk(&valor),
            // La clave es de otro tipo: Redis responde WRONGTYPE (RF-02.63).
            Lectura::Hash => return Err(EmberError::WrongType),
        },
        Command::Set {
            key,
            value,
            ttl,
            options,
        } => {
            // Todas las opciones pasan por set_with: es el unico camino que
            // conoce KEEPTTL (conserva el vencimiento previo) y las
            // condiciones NX/XX (que dejan la clave intacta si no se cumplen).
            let escrito = store.set_with(key.clone(), value.clone(), *ttl, *options)?;
            if options.nx || options.xx {
                // Con NX o XX, Redis responde OK si se escribio y bulk nil si la
                // condicion no se cumple.
                if escrito {
                    encode_simple_string("OK")
                } else {
                    encode_bulk_nil()
                }
            } else {
                encode_simple_string("OK")
            }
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
        Command::Persist { key } => encode_integer(i64::from(store.persist(key))),
        Command::Type { key } => encode_simple_string(match store.value_type(key) {
            Some(tipo) => tipo,
            None => "none",
        }),
        Command::DbSize => encode_integer(cantidad(store.len())),
        Command::FlushDb => {
            store.clear();
            encode_simple_string("OK")
        }
        Command::IncrBy { key, delta } => encode_integer(store.incr_by(key, *delta)?),
        Command::DecrBy { key, delta } => encode_integer(store.decr_by(key, *delta)?),
        Command::MGet { keys } => encode_bulk_array(&store.get_many(keys)?),
        Command::MSet { pares } => {
            store.set_many(pares)?;
            encode_simple_string("OK")
        }
        Command::Scan {
            cursor,
            pattern,
            count,
        } => {
            let (claves, siguiente) = store.scan(*cursor, *count, pattern.as_ref());
            let cursor_texto = siguiente.to_string();
            encode_array(&[
                encode_bulk(cursor_texto.as_bytes()),
                encode_bulk_strings(&claves),
            ])
        }
        Command::Keys { pattern } => encode_bulk_strings(&store.keys(Some(pattern))),
        Command::RandomKey => match store.random_key() {
            Some(clave) => encode_bulk(&clave),
            None => encode_bulk_nil(),
        },
        Command::Append { key, value } => encode_integer(cantidad(store.append(key, value)?)),
        Command::StrLen { key } => encode_integer(cantidad(store.str_len(key)?)),
        Command::GetRange { key, start, end } => encode_bulk(&store.get_range(key, *start, *end)?),
        Command::SetRange { key, offset, value } => {
            encode_integer(cantidad(store.set_range(key, *offset, value)?))
        }
        Command::GetSet { key, value } => match store.get_set(key, value.clone())? {
            Some(valor) => encode_bulk(&valor),
            None => encode_bulk_nil(),
        },
        Command::GetDel { key } => match store.get_del(key)? {
            Some(valor) => encode_bulk(&valor),
            None => encode_bulk_nil(),
        },
        Command::GetEx { key, ttl, persist } => match store.get_ex(key, *ttl, *persist)? {
            Some(valor) => encode_bulk(&valor),
            None => encode_bulk_nil(),
        },
        Command::Copy {
            source,
            destination,
            replace,
        } => encode_integer(i64::from(store.copy(source, destination, *replace)?)),
        Command::Rename {
            source,
            destination,
        } => {
            store.rename(source, destination)?;
            encode_simple_string("OK")
        }
        Command::RenameNx {
            source,
            destination,
        } => encode_integer(i64::from(store.rename_nx(source, destination)?)),
        Command::ExpireAt { key, unix_seconds } => encode_integer(i64::from(
            store.expire_at_unix_ms(key, unix_seconds.saturating_mul(1000)),
        )),
        Command::PExpireAt { key, unix_millis } => {
            encode_integer(i64::from(store.expire_at_unix_ms(key, *unix_millis)))
        }
        Command::PExpire { key, ttl } => encode_integer(i64::from(store.pexpire(key, *ttl))),
        Command::ExpireTime { key } => match store.expire_time(key) {
            TtlAbsoluto::Missing => encode_integer(-2),
            TtlAbsoluto::NoExpiry => encode_integer(-1),
            TtlAbsoluto::ExpiresAtUnixMs(millis) => encode_integer(segundos_unix(millis)),
        },
        Command::PExpireTime { key } => match store.expire_time(key) {
            TtlAbsoluto::Missing => encode_integer(-2),
            TtlAbsoluto::NoExpiry => encode_integer(-1),
            TtlAbsoluto::ExpiresAtUnixMs(millis) => encode_integer(millis),
        },
        Command::HSet { key, pares } => encode_integer(cantidad(store.hset(key, pares)?)),
        Command::HSetNx { key, campo, valor } => {
            encode_integer(i64::from(store.hsetnx(key, campo, valor.clone())?))
        }
        Command::HGet { key, campo } => match store.hget(key, campo)? {
            Some(valor) => encode_bulk(&valor),
            None => encode_bulk_nil(),
        },
        Command::HMGet { key, campos } => encode_bulk_array(&store.hmget(key, campos)?),
        Command::HDel { key, campos } => encode_integer(cantidad(store.hdel(key, campos)?)),
        Command::HExists { key, campo } => encode_integer(i64::from(store.hexists(key, campo)?)),
        Command::HLen { key } => encode_integer(cantidad(store.hlen(key)?)),
        Command::HStrLen { key, campo } => encode_integer(cantidad(store.hstrlen(key, campo)?)),
        Command::HKeys { key } => encode_bulk_strings(&store.hkeys(key)?),
        Command::HVals { key } => encode_bulk_strings(&store.hvals(key)?),
        Command::HGetAll { key } => encode_bulk_strings(&plano(store.hgetall(key)?)),
        Command::HMSet { key, pares } => {
            store.hset(key, pares)?;
            encode_simple_string("OK")
        }
        Command::HIncrBy { key, campo, delta } => {
            encode_integer(store.hincrby(key, campo, *delta)?)
        }
        Command::HScan {
            key,
            cursor,
            pattern,
            count,
        } => {
            let (campos, siguiente) = store.hscan(key, *cursor, *count, pattern.as_ref())?;
            let cursor_texto = siguiente.to_string();
            encode_array(&[
                encode_bulk(cursor_texto.as_bytes()),
                encode_bulk_strings(&plano(campos)),
            ])
        }
    };
    Ok(respuesta)
}

/// Convierte un error de Ember en su frame RESP: `-ERR <mensaje>\r\n`.
///
/// El frame se arma con los encoders de `protocol.rs`, que son la fuente única
/// del formato. Vive en `commands.rs` y no en `error.rs` porque `error.rs` no
/// puede depender de `protocol.rs` (regla de dependencia, design.md §2).
pub fn encode_error_frame(err: &EmberError) -> Bytes {
    match err {
        // Redis manda el tipo equivocado con su propio codigo (RNF-04.6).
        EmberError::WrongType => encode_error_con_codigo("WRONGTYPE", &err.to_string()),
        other => encode_error(&other.to_string()),
    }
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

/// Convierte milisegundos Unix a segundos, redondeando como Redis.
///
/// Redis redondea al segundo mas cercano: `(expire + 500) / 1000`.
fn segundos_unix(millis: i64) -> i64 {
    millis.saturating_add(500) / 1000
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Clock;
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

    /// Construye el frame RESP esperado a partir de una plantilla.
    ///
    /// Cada `~` de la plantilla es un CRLF: las expectativas se leen igual que
    /// las ve el cliente y sin escapes.
    fn esperado(plantilla: &str) -> Vec<u8> {
        let mut frame = Vec::new();
        for byte in plantilla.bytes() {
            if byte == b'~' {
                frame.extend_from_slice(&[13, 10]);
            } else {
                frame.push(byte);
            }
        }
        frame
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
                ttl: None,
                options: SetOptions::default()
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
            esperado("-ERR unknown command 'FOO'~").to_vec()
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
                ttl: Some(Duration::from_secs(30)),
                options: SetOptions::default()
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
                ttl: Some(Duration::from_millis(1500)),
                options: SetOptions::default()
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
    fn set_con_una_opcion_sin_valor_produce_error_de_sintaxis() {
        // Redis responde "syntax error" cuando falta el valor de EX (desviacion 19).
        assert!(matches!(
            parse_command(&args(&["SET", "k", "v", "EX"])),
            Err(EmberError::Syntax)
        ));
    }

    #[test]
    fn set_con_opcion_desconocida_produce_error_de_sintaxis() {
        assert!(matches!(
            parse_command(&args(&["SET", "k", "v", "XX", "10"])),
            Err(EmberError::Syntax)
        ));
    }

    #[test]
    fn set_con_argumentos_de_mas_produce_error_de_sintaxis() {
        // Redis responde "syntax error" y no un error de aridad (desviacion 19).
        assert!(matches!(
            parse_command(&args(&["SET", "k", "v", "EX", "10", "extra"])),
            Err(EmberError::Syntax)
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
        assert_eq!(
            frame(&["PING"], &store).to_vec(),
            esperado("+PONG~").to_vec()
        );
    }

    #[test]
    fn ping_con_mensaje_devuelve_el_mensaje() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["PING", "hola"], &store).to_vec(),
            esperado("$4~hola~").to_vec()
        );
    }

    #[test]
    fn get_devuelve_el_valor() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"valor"), None);
        assert_eq!(
            frame(&["GET", "k"], &store).to_vec(),
            esperado("$5~valor~").to_vec()
        );
    }

    #[test]
    fn get_de_una_clave_inexistente_devuelve_bulk_nil() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["GET", "no-existe"], &store).to_vec(),
            esperado("$-1~").to_vec()
        );
    }

    #[test]
    fn set_responde_ok() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["SET", "k", "v"], &store).to_vec(),
            esperado("+OK~").to_vec()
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
            esperado("+OK~").to_vec()
        );
        // La clave ya no expira (RF-02.8).
        clock.advance(Duration::from_secs(120));
        assert_eq!(
            frame(&["TTL", "k"], &store).to_vec(),
            esperado(":-1~").to_vec()
        );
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
        assert_eq!(
            frame(&["DEL", "a"], &store).to_vec(),
            esperado(":0~").to_vec()
        );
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
        assert_eq!(
            frame(&["TTL", "k"], &store).to_vec(),
            esperado(":50~").to_vec()
        );
    }

    #[test]
    fn ttl_de_una_clave_sin_ttl_responde_menos_uno() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert_eq!(
            frame(&["TTL", "k"], &store).to_vec(),
            esperado(":-1~").to_vec()
        );
    }

    #[test]
    fn ttl_de_una_clave_inexistente_responde_menos_dos() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["TTL", "no-existe"], &store).to_vec(),
            esperado(":-2~").to_vec()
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
            esperado(":50000~").to_vec()
        );
    }

    #[test]
    fn pttl_repite_los_sentinelas_de_ttl() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert_eq!(
            frame(&["PTTL", "k"], &store).to_vec(),
            esperado(":-1~").to_vec()
        );
        assert_eq!(
            frame(&["PTTL", "no-existe"], &store).to_vec(),
            esperado(":-2~").to_vec()
        );
    }

    #[test]
    fn expire_responde_uno_sobre_una_clave_existente() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert_eq!(
            frame(&["EXPIRE", "k", "30"], &store).to_vec(),
            esperado(":1~").to_vec()
        );
    }

    #[test]
    fn expire_responde_cero_sobre_una_clave_inexistente() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["EXPIRE", "no-existe", "30"], &store).to_vec(),
            esperado(":0~").to_vec()
        );
    }

    #[test]
    fn expire_con_ttl_no_positivo_borra_la_clave() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert_eq!(
            frame(&["EXPIRE", "k", "0"], &store).to_vec(),
            esperado(":1~").to_vec()
        );
        assert!(store.get(b"k").is_none());
    }

    #[test]
    fn incr_responde_el_nuevo_valor() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["INCR", "k"], &store).to_vec(),
            esperado(":1~").to_vec()
        );
        assert_eq!(
            frame(&["INCR", "k"], &store).to_vec(),
            esperado(":2~").to_vec()
        );
    }

    #[test]
    fn decr_responde_el_nuevo_valor() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["DECR", "k"], &store).to_vec(),
            esperado(":-1~").to_vec()
        );
    }

    #[test]
    fn incr_sobre_un_valor_no_entero_produce_el_error_de_redis() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"abc"), None);
        assert_eq!(
            frame(&["INCR", "k"], &store).to_vec(),
            esperado("-ERR value is not an integer or out of range~").to_vec()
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
            esperado("-ERR increment or decrement would overflow~").to_vec()
        );
    }

    #[test]
    fn decr_sobre_un_valor_no_entero_produce_el_error_de_redis() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"abc"), None);
        assert_eq!(
            frame(&["DECR", "k"], &store).to_vec(),
            esperado("-ERR value is not an integer or out of range~").to_vec()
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
    // --------------------------------------- T11.6 SET con NX, XX y KEEPTTL

    #[test]
    fn set_con_nx_solo_escribe_si_la_clave_no_existe() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["SET", "k", "v", "NX"], &store).to_vec(),
            esperado("+OK~")
        );
        // La segunda escritura no cambia el valor.
        assert_eq!(
            frame(&["SET", "k", "v2", "NX"], &store).to_vec(),
            esperado("$-1~")
        );
        assert_eq!(
            store.get(b"k").map(|valor| valor.to_vec()),
            Some(b"v".to_vec())
        );
    }

    #[test]
    fn set_con_xx_solo_escribe_si_la_clave_existe() {
        let (_clock, store) = store();
        // La clave no existe: no se escribe.
        assert_eq!(
            frame(&["SET", "k", "v", "XX"], &store).to_vec(),
            esperado("$-1~")
        );
        assert!(store.get(b"k").is_none());

        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"antes"), None);
        assert_eq!(
            frame(&["SET", "k", "v", "XX"], &store).to_vec(),
            esperado("+OK~")
        );
        assert_eq!(
            store.get(b"k").map(|valor| valor.to_vec()),
            Some(b"v".to_vec())
        );
    }

    #[test]
    fn set_con_nx_y_xx_juntos_produce_error_de_sintaxis() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["SET", "k", "v", "NX", "XX"], &store).to_vec(),
            esperado("-ERR syntax error~")
        );
    }

    #[test]
    fn set_con_keepttl_conserva_el_ttl_previo() {
        let (clock, store) = store();
        store.set(
            Bytes::from_static(b"k"),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        clock.advance(Duration::from_secs(10));
        assert_eq!(
            frame(&["SET", "k", "v2", "KEEPTTL"], &store).to_vec(),
            esperado("+OK~")
        );
        // Quedan 50 s: el vencimiento previo se conserva (RF-02.25).
        assert_eq!(frame(&["TTL", "k"], &store).to_vec(), esperado(":50~"));
    }

    #[test]
    fn set_acepta_las_opciones_en_cualquier_orden() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["SET", "k", "v", "NX", "EX", "60"], &store).to_vec(),
            esperado("+OK~")
        );
        assert_eq!(
            frame(&["SET", "k2", "v", "EX", "60", "NX"], &store).to_vec(),
            esperado("+OK~")
        );
        // Las dos claves existen y tienen TTL.
        assert_eq!(frame(&["TTL", "k"], &store).to_vec(), esperado(":60~"));
        assert_eq!(frame(&["TTL", "k2"], &store).to_vec(), esperado(":60~"));
    }

    // ------------------------------- T11.7 PERSIST, TYPE, DBSIZE y FLUSHDB

    #[test]
    fn persist_responde_uno_si_la_clave_tenia_ttl() {
        let (_clock, store) = store();
        store.set(
            Bytes::from_static(b"k"),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        assert_eq!(frame(&["PERSIST", "k"], &store).to_vec(), esperado(":1~"));
        assert_eq!(frame(&["TTL", "k"], &store).to_vec(), esperado(":-1~"));
    }

    #[test]
    fn persist_responde_cero_sin_ttl_o_inexistente() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert_eq!(frame(&["PERSIST", "k"], &store).to_vec(), esperado(":0~"));
        assert_eq!(
            frame(&["PERSIST", "no-existe"], &store).to_vec(),
            esperado(":0~")
        );
    }

    #[test]
    fn type_responde_string_o_none() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert_eq!(frame(&["TYPE", "k"], &store).to_vec(), esperado("+string~"));
        assert_eq!(
            frame(&["TYPE", "no-existe"], &store).to_vec(),
            esperado("+none~")
        );
    }

    #[test]
    fn dbsize_responde_la_cantidad_de_claves() {
        let (_clock, store) = store();
        assert_eq!(frame(&["DBSIZE"], &store).to_vec(), esperado(":0~"));
        store.set(Bytes::from_static(b"a"), Bytes::from_static(b"1"), None);
        store.set(Bytes::from_static(b"b"), Bytes::from_static(b"2"), None);
        assert_eq!(frame(&["DBSIZE"], &store).to_vec(), esperado(":2~"));
    }

    #[test]
    fn flushdb_vacia_el_keyspace() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"a"), Bytes::from_static(b"1"), None);
        assert_eq!(frame(&["FLUSHDB"], &store).to_vec(), esperado("+OK~"));
        assert_eq!(frame(&["DBSIZE"], &store).to_vec(), esperado(":0~"));
        assert!(store.get(b"a").is_none());
    }

    // ------------------------------- T11.8 INCRBY, DECRBY, MGET y MSET

    #[test]
    fn incrby_y_decrby_mueven_el_contador() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["INCRBY", "c", "5"], &store).to_vec(),
            esperado(":5~")
        );
        assert_eq!(
            frame(&["INCRBY", "c", "3"], &store).to_vec(),
            esperado(":8~")
        );
        assert_eq!(
            frame(&["DECRBY", "c", "4"], &store).to_vec(),
            esperado(":4~")
        );
    }

    #[test]
    fn incrby_con_un_delta_no_numerico_produce_not_an_integer() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["INCRBY", "c", "abc"], &store).to_vec(),
            esperado("-ERR value is not an integer or out of range~")
        );
    }

    #[test]
    fn mget_devuelve_los_valores_en_el_orden_de_las_claves() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"a"), Bytes::from_static(b"1"), None);
        store.set(Bytes::from_static(b"b"), Bytes::from_static(b"2"), None);
        assert_eq!(
            frame(&["MGET", "a", "b"], &store).to_vec(),
            esperado("*2~$1~1~$1~2~")
        );
    }

    #[test]
    fn mget_devuelve_bulk_nil_para_una_clave_inexistente() {
        let (_clock, store) = store();
        store.set(Bytes::from_static(b"a"), Bytes::from_static(b"1"), None);
        assert_eq!(
            frame(&["MGET", "a", "no-existe"], &store).to_vec(),
            esperado("*2~$1~1~$-1~")
        );
    }

    #[test]
    fn mset_escribe_varias_claves() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["MSET", "a", "1", "b", "2"], &store).to_vec(),
            esperado("+OK~")
        );
        assert_eq!(
            store.get(b"a").map(|valor| valor.to_vec()),
            Some(b"1".to_vec())
        );
        assert_eq!(
            store.get(b"b").map(|valor| valor.to_vec()),
            Some(b"2".to_vec())
        );
    }

    #[test]
    fn mset_con_una_aridad_impar_produce_error_de_arity() {
        assert!(matches!(
            parse_command(&args(&["MSET", "a", "1", "b"])),
            Err(EmberError::WrongArity { command: "MSET" })
        ));
    }

    #[test]
    fn mget_sin_claves_produce_error_de_arity() {
        assert!(matches!(
            parse_command(&args(&["MGET"])),
            Err(EmberError::WrongArity { command: "MGET" })
        ));
    }

    // ------------------------------------------------- iteración del keyspace

    #[test]
    fn parsea_scan_con_cursor_y_opciones() {
        let parsed = parse_command(&args(&["SCAN", "0", "MATCH", "a:*", "COUNT", "5"]));
        assert!(matches!(
            parsed,
            Ok(Command::Scan {
                cursor: 0,
                count: 5,
                ..
            })
        ));
    }

    #[test]
    fn scan_sin_opciones_usa_el_count_por_defecto() {
        let parsed = parse_command(&args(&["SCAN", "0"]));
        assert!(matches!(
            parsed,
            Ok(Command::Scan {
                cursor: 0,
                count: 10,
                ..
            })
        ));
    }

    #[test]
    fn scan_acepta_las_opciones_en_cualquier_orden() {
        let parsed = parse_command(&args(&["scan", "42", "count", "3", "match", "x*"]));
        assert!(matches!(
            parsed,
            Ok(Command::Scan {
                cursor: 42,
                count: 3,
                ..
            })
        ));
    }

    #[test]
    fn scan_sin_cursor_produce_error_de_arity() {
        assert!(matches!(
            parse_command(&args(&["SCAN"])),
            Err(EmberError::WrongArity { command: "SCAN" })
        ));
    }

    #[test]
    fn scan_con_un_cursor_invalido_produce_el_error_de_redis() {
        assert!(matches!(
            parse_command(&args(&["SCAN", "abc"])),
            Err(EmberError::InvalidCursor)
        ));
    }

    #[test]
    fn scan_con_count_no_positivo_produce_el_error_de_redis() {
        assert!(matches!(
            parse_command(&args(&["SCAN", "0", "COUNT", "0"])),
            Err(EmberError::InvalidCount)
        ));
        assert!(matches!(
            parse_command(&args(&["SCAN", "0", "COUNT", "-3"])),
            Err(EmberError::InvalidCount)
        ));
    }

    #[test]
    fn scan_con_count_no_numerico_produce_error_de_sintaxis() {
        assert!(matches!(
            parse_command(&args(&["SCAN", "0", "COUNT", "x"])),
            Err(EmberError::Syntax)
        ));
    }

    #[test]
    fn scan_con_una_opcion_desconocida_produce_error_de_sintaxis() {
        assert!(matches!(
            parse_command(&args(&["SCAN", "0", "LIMIT", "3"])),
            Err(EmberError::Syntax)
        ));
    }

    #[test]
    fn scan_con_una_opcion_sin_valor_produce_error_de_sintaxis() {
        assert!(matches!(
            parse_command(&args(&["SCAN", "0", "MATCH"])),
            Err(EmberError::Syntax)
        ));
    }

    #[test]
    fn keys_exige_un_patron() {
        assert!(matches!(
            parse_command(&args(&["KEYS"])),
            Err(EmberError::WrongArity { command: "KEYS" })
        ));
    }

    #[test]
    fn randomkey_no_acepta_argumentos() {
        assert!(matches!(
            parse_command(&args(&["RANDOMKEY", "x"])),
            Err(EmberError::WrongArity {
                command: "RANDOMKEY"
            })
        ));
    }

    #[test]
    fn scan_responde_el_cursor_y_el_lote_de_claves() {
        let store = EmberStore::with_clock(1, Arc::new(ManualClock::new()));
        store.set(Bytes::from_static(b"a"), Bytes::from_static(b"v"), None);
        store.set(Bytes::from_static(b"b"), Bytes::from_static(b"v"), None);
        assert_eq!(
            frame(&["SCAN", "0"], &store),
            esperado("*2~$1~0~*2~$1~a~$1~b~")
        );
    }

    #[test]
    fn keys_responde_un_array_de_claves() {
        let store = EmberStore::with_clock(1, Arc::new(ManualClock::new()));
        store.set(Bytes::from_static(b"a:1"), Bytes::from_static(b"v"), None);
        store.set(Bytes::from_static(b"a:2"), Bytes::from_static(b"v"), None);
        store.set(Bytes::from_static(b"b:1"), Bytes::from_static(b"v"), None);
        assert_eq!(
            frame(&["KEYS", "a:*"], &store),
            esperado("*2~$3~a:1~$3~a:2~")
        );
    }

    #[test]
    fn randomkey_responde_un_bulk_nil_si_el_keyspace_esta_vacio() {
        let (_clock, store) = store();
        assert_eq!(frame(&["RANDOMKEY"], &store), esperado("$-1~"));
    }

    #[test]
    fn randomkey_responde_un_bulk_con_la_clave() {
        let store = EmberStore::with_clock(1, Arc::new(ManualClock::new()));
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert_eq!(frame(&["RANDOMKEY"], &store), esperado("$1~k~"));
    }

    #[test]
    fn el_cursor_invalido_se_responde_con_el_error_de_redis() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["SCAN", "abc"], &store),
            esperado("-ERR invalid cursor~")
        );
    }

    // ------------------------------------------- H17: strings avanzados

    #[test]
    fn append_devuelve_la_longitud_nueva() {
        let (_clock, store) = store();
        assert_eq!(frame(&["APPEND", "k", "hola"], &store), esperado(":4~"));
        assert_eq!(frame(&["APPEND", "k", " mundo"], &store), esperado(":10~"));
        assert_eq!(frame(&["GET", "k"], &store), esperado("$10~hola mundo~"));
    }

    #[test]
    fn append_preserva_el_ttl() {
        let (_clock, store) = store();
        frame(&["SET", "k", "v", "EX", "60"], &store);
        assert_eq!(frame(&["APPEND", "k", "w"], &store), esperado(":2~"));
        assert_eq!(frame(&["TTL", "k"], &store), esperado(":60~"));
    }

    #[test]
    fn strlen_devuelve_la_longitud() {
        let (_clock, store) = store();
        assert_eq!(frame(&["STRLEN", "k"], &store), esperado(":0~"));
        frame(&["SET", "k", "hola"], &store);
        assert_eq!(frame(&["STRLEN", "k"], &store), esperado(":4~"));
    }

    #[test]
    fn getrange_recorta_y_soporta_indices_negativos() {
        let (_clock, store) = store();
        frame(&["SET", "k", "Hello World"], &store);
        assert_eq!(
            frame(&["GETRANGE", "k", "0", "4"], &store),
            esperado("$5~Hello~")
        );
        assert_eq!(
            frame(&["GETRANGE", "k", "-5", "-1"], &store),
            esperado("$5~World~")
        );
        assert_eq!(
            frame(&["GETRANGE", "k", "0", "100"], &store),
            esperado("$11~Hello World~")
        );
        assert_eq!(
            frame(&["GETRANGE", "k", "9", "2"], &store),
            esperado("$0~~")
        );
    }

    #[test]
    fn getrange_sobre_una_clave_inexistente_es_vacio() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["GETRANGE", "k", "0", "-1"], &store),
            esperado("$0~~")
        );
    }

    #[test]
    fn getrange_con_un_indice_no_numerico_es_el_error_de_redis() {
        let (_clock, store) = store();
        frame(&["SET", "k", "v"], &store);
        assert_eq!(
            frame(&["GETRANGE", "k", "abc", "1"], &store),
            esperado("-ERR value is not an integer or out of range~")
        );
    }

    #[test]
    fn setrange_devuelve_la_longitud_resultante() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["SETRANGE", "k", "5", "AB"], &store),
            esperado(":7~")
        );
        assert_eq!(frame(&["STRLEN", "k"], &store), esperado(":7~"));
    }

    #[test]
    fn setrange_con_un_offset_negativo_es_el_error_de_redis() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["SETRANGE", "k", "-1", "AB"], &store),
            esperado("-ERR offset is out of range~")
        );
    }

    #[test]
    fn setrange_con_un_offset_no_numerico_es_el_error_de_redis() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["SETRANGE", "k", "abc", "AB"], &store),
            esperado("-ERR value is not an integer or out of range~")
        );
    }

    #[test]
    fn getset_devuelve_el_valor_anterior() {
        let (_clock, store) = store();
        assert_eq!(frame(&["GETSET", "k", "nuevo"], &store), esperado("$-1~"));
        assert_eq!(frame(&["GET", "k"], &store), esperado("$5~nuevo~"));
    }

    #[test]
    fn getdel_devuelve_el_valor_y_borra_la_clave() {
        let (_clock, store) = store();
        frame(&["SET", "k", "v"], &store);
        assert_eq!(frame(&["GETDEL", "k"], &store), esperado("$1~v~"));
        assert_eq!(frame(&["EXISTS", "k"], &store), esperado(":0~"));
    }

    #[test]
    fn getex_fija_el_ttl_y_persist_lo_quita() {
        let (_clock, store) = store();
        frame(&["SET", "k", "v"], &store);
        assert_eq!(
            frame(&["GETEX", "k", "EX", "60"], &store),
            esperado("$1~v~")
        );
        assert_eq!(frame(&["TTL", "k"], &store), esperado(":60~"));
        assert_eq!(frame(&["GETEX", "k", "PERSIST"], &store), esperado("$1~v~"));
        assert_eq!(frame(&["TTL", "k"], &store), esperado(":-1~"));
    }

    #[test]
    fn getex_sobre_una_clave_inexistente_devuelve_bulk_nil() {
        let (_clock, store) = store();
        assert_eq!(frame(&["GETEX", "k", "EX", "60"], &store), esperado("$-1~"));
        assert_eq!(frame(&["EXISTS", "k"], &store), esperado(":0~"));
    }

    #[test]
    fn getex_con_ex_y_px_juntos_es_un_error_de_sintaxis() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["GETEX", "k", "EX", "10", "PX", "1000"], &store),
            esperado("-ERR syntax error~")
        );
    }

    #[test]
    fn getex_con_un_plazo_invalido_es_el_error_de_redis() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["GETEX", "k", "EX", "0"], &store),
            esperado("-ERR invalid expire time in 'GETEX' command~")
        );
    }

    #[test]
    fn getex_con_una_opcion_desconocida_es_un_error_de_sintaxis() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["GETEX", "k", "XX", "10"], &store),
            esperado("-ERR syntax error~")
        );
    }

    #[test]
    fn copy_copia_el_valor_y_el_ttl() {
        let (_clock, store) = store();
        frame(&["SET", "o", "v", "EX", "60"], &store);
        assert_eq!(frame(&["COPY", "o", "d"], &store), esperado(":1~"));
        assert_eq!(frame(&["GET", "d"], &store), esperado("$1~v~"));
        assert_eq!(frame(&["TTL", "d"], &store), esperado(":60~"));
    }

    #[test]
    fn copy_sin_replace_no_sobrecribe_el_destino() {
        let (_clock, store) = store();
        frame(&["SET", "o", "v"], &store);
        frame(&["SET", "d", "w"], &store);
        assert_eq!(frame(&["COPY", "o", "d"], &store), esperado(":0~"));
        assert_eq!(frame(&["GET", "d"], &store), esperado("$1~w~"));
        assert_eq!(
            frame(&["COPY", "o", "d", "REPLACE"], &store),
            esperado(":1~")
        );
        assert_eq!(frame(&["GET", "d"], &store), esperado("$1~v~"));
    }

    #[test]
    fn copy_de_una_clave_inexistente_es_el_error_de_redis() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["COPY", "nope", "d"], &store),
            esperado("-ERR no such key~")
        );
    }

    #[test]
    fn copy_a_si_mismo_es_el_error_de_redis() {
        let (_clock, store) = store();
        frame(&["SET", "k", "v"], &store);
        assert_eq!(
            frame(&["COPY", "k", "k"], &store),
            esperado("-ERR source and destination objects are the same~")
        );
    }

    #[test]
    fn rename_traslada_el_valor_y_el_ttl() {
        let (_clock, store) = store();
        frame(&["SET", "o", "v", "EX", "60"], &store);
        assert_eq!(frame(&["RENAME", "o", "d"], &store), esperado("+OK~"));
        assert_eq!(frame(&["EXISTS", "o"], &store), esperado(":0~"));
        assert_eq!(frame(&["GET", "d"], &store), esperado("$1~v~"));
        assert_eq!(frame(&["TTL", "d"], &store), esperado(":60~"));
    }

    #[test]
    fn rename_de_una_clave_inexistente_es_el_error_de_redis() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["RENAME", "nope", "d"], &store),
            esperado("-ERR no such key~")
        );
    }

    #[test]
    fn rename_nx_devuelve_cero_si_el_destino_existe() {
        let (_clock, store) = store();
        frame(&["SET", "o", "v"], &store);
        frame(&["SET", "d", "w"], &store);
        assert_eq!(frame(&["RENAMENX", "o", "d"], &store), esperado(":0~"));
        assert_eq!(frame(&["EXISTS", "o"], &store), esperado(":1~"));
    }

    // --------------------------------------------- H17: TTL absoluto

    #[test]
    fn expireat_fija_el_ttl_absoluto() {
        let (clock, store) = store();
        frame(&["SET", "k", "v"], &store);
        let unix = clock.unix_now_ms() / 1000 + 60;
        let marca = unix.to_string();
        assert_eq!(
            frame(&["EXPIREAT", "k", marca.as_str()], &store),
            esperado(":1~")
        );
        let expiracion = format!(":{unix}~");
        assert_eq!(frame(&["EXPIRETIME", "k"], &store), esperado(&expiracion));
    }

    #[test]
    fn pexpireat_fija_el_ttl_absoluto_en_milisegundos() {
        let (clock, store) = store();
        frame(&["SET", "k", "v"], &store);
        let unix = clock.unix_now_ms() + 60_000;
        let marca = unix.to_string();
        assert_eq!(
            frame(&["PEXPIREAT", "k", marca.as_str()], &store),
            esperado(":1~")
        );
        let expiracion = format!(":{unix}~");
        assert_eq!(frame(&["PEXPIRETIME", "k"], &store), esperado(&expiracion));
    }

    #[test]
    fn expiretime_devuelve_los_sentinelas_de_redis() {
        let (_clock, store) = store();
        frame(&["SET", "k", "v"], &store);
        assert_eq!(frame(&["EXPIRETIME", "k"], &store), esperado(":-1~"));
        assert_eq!(frame(&["PEXPIRETIME", "k"], &store), esperado(":-1~"));
        assert_eq!(frame(&["EXPIRETIME", "nope"], &store), esperado(":-2~"));
        assert_eq!(frame(&["PEXPIRETIME", "nope"], &store), esperado(":-2~"));
    }

    #[test]
    fn expireat_en_el_pasado_borra_la_clave() {
        let (clock, store) = store();
        frame(&["SET", "k", "v"], &store);
        let unix = (clock.unix_now_ms() / 1000 - 60).to_string();
        assert_eq!(
            frame(&["EXPIREAT", "k", unix.as_str()], &store),
            esperado(":1~")
        );
        assert_eq!(frame(&["EXISTS", "k"], &store), esperado(":0~"));
    }

    #[test]
    fn pexpire_borra_la_clave_con_un_plazo_de_cero() {
        let (_clock, store) = store();
        frame(&["SET", "k", "v"], &store);
        assert_eq!(frame(&["PEXPIRE", "k", "0"], &store), esperado(":1~"));
        assert_eq!(frame(&["EXISTS", "k"], &store), esperado(":0~"));
    }

    #[test]
    fn pexpire_fija_el_ttl_en_milisegundos() {
        let (_clock, store) = store();
        frame(&["SET", "k", "v"], &store);
        assert_eq!(frame(&["PEXPIRE", "k", "60000"], &store), esperado(":1~"));
        assert_eq!(frame(&["TTL", "k"], &store), esperado(":60~"));
    }

    #[test]
    fn los_comandos_nuevos_rechazan_la_aridad_incorrecta() {
        let (_clock, store) = store();
        for linea in [
            vec!["APPEND", "k"],
            vec!["STRLEN"],
            vec!["GETRANGE", "k", "0"],
            vec!["SETRANGE", "k", "0"],
            vec!["GETSET", "k"],
            vec!["GETDEL"],
            vec!["GETEX"],
            vec!["COPY", "k"],
            vec!["RENAME", "k"],
            vec!["RENAMENX", "k"],
            vec!["EXPIREAT", "k"],
            vec!["PEXPIREAT", "k"],
            vec!["PEXPIRE", "k"],
            vec!["EXPIRETIME"],
            vec!["PEXPIRETIME"],
        ] {
            let respuesta = frame(&linea, &store);
            assert!(
                respuesta.starts_with(b"-ERR wrong number of arguments"),
                "aridad aceptada de {linea:?}: {respuesta:?}"
            );
        }
    }
    // ------------------------------------------------------- H18: los hashes

    #[test]
    fn hset_devuelve_la_cantidad_de_campos_nuevos() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["HSET", "h", "f1", "v1", "f2", "v2"], &store),
            esperado(":2~")
        );
        // Sobrescribir un campo que ya existe no cuenta como campo nuevo.
        assert_eq!(frame(&["HSET", "h", "f1", "otro"], &store), esperado(":0~"));
    }

    #[test]
    fn hmset_devuelve_ok() {
        let (_clock, store) = store();
        assert_eq!(
            frame(&["HMSET", "h", "f1", "v1", "f2", "v2"], &store),
            esperado("+OK~")
        );
        assert_eq!(frame(&["HLEN", "h"], &store), esperado(":2~"));
    }

    #[test]
    fn hget_lee_un_campo_y_devuelve_nil_si_no_existe() {
        let (_clock, store) = store();
        frame(&["HSET", "h", "f1", "v1"], &store);
        assert_eq!(frame(&["HGET", "h", "f1"], &store), esperado("$2~v1~"));
        assert_eq!(frame(&["HGET", "h", "no"], &store), esperado("$-1~"));
        assert_eq!(
            frame(&["HGET", "no-existe", "f1"], &store),
            esperado("$-1~")
        );
    }

    #[test]
    fn hmget_devuelve_los_campos_en_el_order_pedido() {
        let (_clock, store) = store();
        frame(&["HSET", "h", "f1", "v1"], &store);
        assert_eq!(
            frame(&["HMGET", "h", "f1", "no"], &store),
            esperado("*2~$2~v1~$-1~")
        );
    }

    #[test]
    fn hdel_borra_campos_y_la_clave_se_van_sin_campos() {
        let (_clock, store) = store();
        frame(&["HSET", "h", "f1", "v1", "f2", "v2"], &store);
        assert_eq!(frame(&["HDEL", "h", "f1"], &store), esperado(":1~"));
        assert_eq!(frame(&["EXISTS", "h"], &store), esperado(":1~"));
        assert_eq!(frame(&["HDEL", "h", "f2"], &store), esperado(":1~"));
        // La clave se fue del keyspace con su ultimo campo.
        assert_eq!(frame(&["EXISTS", "h"], &store), esperado(":0~"));
    }

    #[test]
    fn hexists_hlen_y_hstrlen() {
        let (_clock, store) = store();
        frame(&["HSET", "h", "f1", "hola"], &store);
        assert_eq!(frame(&["HEXISTS", "h", "f1"], &store), esperado(":1~"));
        assert_eq!(frame(&["HEXISTS", "h", "no"], &store), esperado(":0~"));
        assert_eq!(frame(&["HLEN", "h"], &store), esperado(":1~"));
        assert_eq!(frame(&["HSTRLEN", "h", "f1"], &store), esperado(":4~"));
    }

    #[test]
    fn hkeys_hvals_y_hgetall_devuelven_los_campos_ordenados() {
        let (_clock, store) = store();
        frame(&["HSET", "h", "b", "2", "a", "1"], &store);
        assert_eq!(frame(&["HKEYS", "h"], &store), esperado("*2~$1~a~$1~b~"));
        assert_eq!(frame(&["HVALS", "h"], &store), esperado("*2~$1~1~$1~2~"));
        assert_eq!(
            frame(&["HGETALL", "h"], &store),
            esperado("*4~$1~a~$1~1~$1~b~$1~2~")
        );
    }

    #[test]
    fn hincrby_incrementa_un_campo() {
        let (_clock, store) = store();
        assert_eq!(frame(&["HINCRBY", "h", "n", "5"], &store), esperado(":5~"));
        assert_eq!(frame(&["HINCRBY", "h", "n", "-2"], &store), esperado(":3~"));
    }

    #[test]
    fn hincrby_rechaza_un_delta_no_numerico() {
        let (_clock, store) = store();
        let respuesta = frame(&["HINCRBY", "h", "n", "hola"], &store);
        assert!(
            respuesta.starts_with(b"-ERR value is not an integer"),
            "respuesta inesperada: {respuesta:?}"
        );
    }

    #[test]
    fn hscan_devuelve_el_cursor_y_los_campos() {
        let (_clock, store) = store();
        frame(&["HSET", "h", "a", "1", "b", "2"], &store);
        assert_eq!(
            frame(&["HSCAN", "h", "0"], &store),
            esperado("*2~$1~0~*4~$1~a~$1~1~$1~b~$1~2~")
        );
    }

    #[test]
    fn hscan_filtra_los_campos_con_match() {
        let (_clock, store) = store();
        frame(&["HSET", "h", "a:1", "1", "b:1", "2"], &store);
        assert_eq!(
            frame(&["HSCAN", "h", "0", "MATCH", "a:*"], &store),
            esperado("*2~$1~0~*2~$3~a:1~$1~1~")
        );
    }

    #[test]
    fn hsetnx_solo_crea_el_campo_si_no_existe() {
        let (_clock, store) = store();
        assert_eq!(frame(&["HSETNX", "h", "f", "v1"], &store), esperado(":1~"));
        assert_eq!(frame(&["HSETNX", "h", "f", "v2"], &store), esperado(":0~"));
        assert_eq!(frame(&["HGET", "h", "f"], &store), esperado("$2~v1~"));
    }

    #[test]
    fn type_de_un_hash_devuelve_hash() {
        let (_clock, store) = store();
        frame(&["HSET", "h", "f1", "v1"], &store);
        assert_eq!(frame(&["TYPE", "h"], &store), esperado("+hash~"));
    }

    #[test]
    fn get_sobre_un_hash_devuelve_wrongtype() {
        let (_clock, store) = store();
        frame(&["HSET", "h", "f1", "v1"], &store);
        assert_eq!(
            frame(&["GET", "h"], &store),
            esperado("-WRONGTYPE Operation against a key holding the wrong kind of value~")
        );
    }

    #[test]
    fn los_comandos_de_string_sobre_un_hash_dan_wrongtype() {
        let (_clock, store) = store();
        frame(&["HSET", "h", "f1", "v1"], &store);
        for linea in [
            vec!["GET", "h"],
            vec!["APPEND", "h", "x"],
            vec!["STRLEN", "h"],
            vec!["GETRANGE", "h", "0", "1"],
            vec!["SET", "h", "x"],
            vec!["GETSET", "h", "x"],
            vec!["GETDEL", "h"],
            vec!["INCR", "h"],
        ] {
            let respuesta = frame(&linea, &store);
            assert!(
                respuesta.starts_with(b"-WRONGTYPE "),
                "respuesta sin WRONGTYPE de {linea:?}: {respuesta:?}"
            );
        }
    }

    #[test]
    fn los_comandos_hash_rechazan_la_aridad_incorrecta() {
        let (_clock, store) = store();
        for linea in [
            vec!["HSET"],
            vec!["HSET", "h"],
            vec!["HSET", "h", "f"],
            vec!["HMSET", "h", "f"],
            vec!["HSETNX", "h", "f"],
            vec!["HGET", "h"],
            vec!["HMGET"],
            vec!["HDEL"],
            vec!["HEXISTS", "h"],
            vec!["HLEN"],
            vec!["HSTRLEN", "h"],
            vec!["HKEYS"],
            vec!["HVALS"],
            vec!["HGETALL"],
            vec!["HINCRBY", "h", "f"],
            vec!["HSCAN", "h"],
        ] {
            let respuesta = frame(&linea, &store);
            assert!(
                respuesta.starts_with(b"-ERR wrong number of arguments"),
                "aridad aceptada de {linea:?}: {respuesta:?}"
            );
        }
    }

    #[test]
    fn hscan_rechaza_un_cursor_invalido() {
        let (_clock, store) = store();
        let respuesta = frame(&["HSCAN", "h", "no-cursor"], &store);
        assert!(
            respuesta.starts_with(b"-ERR invalid cursor"),
            "respuesta inesperada: {respuesta:?}"
        );
    }
}
