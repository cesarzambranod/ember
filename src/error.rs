//! Taxonomía de errores de Ember.
//!
//! Todo error de runtime se representa con `EmberError` y se serializa como
//! `-ERR <mensaje>\r\n`. Los mensajes de Redis que forman parte del contrato
//! (`NotAnInteger`, `Overflow`) se copian textualmente para compatibilidad.

use thiserror::Error;

/// Error de runtime de Ember.
#[derive(Debug, Error)]
pub enum EmberError {
    /// Frame malformado o longitud declarada inconsistente con el payload.
    #[error("protocol error: {0}")]
    Protocol(String),

    /// Cantidad de argumentos distinta de la aridad admitida por el comando.
    #[error("wrong number of arguments for '{command}' command")]
    WrongArity {
        /// Nombre canónico del comando, en mayúsculas.
        command: &'static str,
    },

    /// Comando fuera del conjunto soportado en v0.1.
    #[error("unknown command '{command}'")]
    UnknownCommand {
        /// Nombre del comando tal como lo envió el cliente.
        command: String,
    },

    /// Combinación de opciones inválida (por ejemplo, `EX` y `PX` juntas).
    #[error("syntax error")]
    Syntax,

    /// Cursor de `SCAN` que no es un entero decimal.
    #[error("invalid cursor")]
    InvalidCursor,

    /// `COUNT` de `SCAN` que no es positivo.
    #[error("COUNT must be > 0")]
    InvalidCount,

    /// El valor almacenado no es un entero `i64` válido.
    #[error("value is not an integer or out of range")]
    NotAnInteger,

    /// La operación de contador desborda el rango de `i64`.
    #[error("increment or decrement would overflow")]
    Overflow,

    /// Valor de expiración inválido para el comando indicado.
    #[error("invalid expire time in '{command}' command")]
    InvalidExpireTime {
        /// Nombre canónico del comando, en mayúsculas.
        command: &'static str,
    },

    /// Origen inexistente en `COPY`, `RENAME` o `RENAMENX`.
    #[error("no such key")]
    NoSuchKey,

    /// `SETRANGE` con un offset negativo.
    #[error("offset is out of range")]
    OffsetOutOfRange,

    /// `COPY` con origen y destino iguales.
    #[error("source and destination objects are the same")]
    SameSourceAndDestination,

    /// El string resultante supera el tamano maximo permitido.
    #[error("string exceeds maximum allowed size (proto-max-bulk-len)")]
    StringTooLong,

    /// La clave existe con otro tipo: un hash donde se esperaba un string.
    ///
    /// Redis responde con el codigo `WRONGTYPE` y no con `ERR` (RNF-04.6).
    #[error("Operation against a key holding the wrong kind of value")]
    WrongType,

    /// Fallo de entrada/salida del socket o del store.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error;

    #[test]
    fn display_protocol_incluye_el_detalle() {
        let err = EmberError::Protocol("prefijo desconocido".to_string());
        assert_eq!(err.to_string(), "protocol error: prefijo desconocido");
    }

    #[test]
    fn display_wrong_arity_usa_el_nombre_canonico() {
        let err = EmberError::WrongArity { command: "GET" };
        assert_eq!(
            err.to_string(),
            "wrong number of arguments for 'GET' command"
        );
    }

    #[test]
    fn display_unknown_command_usa_el_nombre_recibido() {
        let err = EmberError::UnknownCommand {
            command: "foo".to_string(),
        };
        assert_eq!(err.to_string(), "unknown command 'foo'");
    }

    #[test]
    fn display_syntax_es_el_de_redis() {
        assert_eq!(EmberError::Syntax.to_string(), "syntax error");
    }

    #[test]
    fn display_invalid_cursor_coincide_con_redis() {
        assert_eq!(EmberError::InvalidCursor.to_string(), "invalid cursor");
    }

    #[test]
    fn display_invalid_count_coincide_con_redis() {
        assert_eq!(EmberError::InvalidCount.to_string(), "COUNT must be > 0");
    }

    #[test]
    fn display_not_an_integer_coincide_textualmente_con_redis() {
        assert_eq!(
            EmberError::NotAnInteger.to_string(),
            "value is not an integer or out of range"
        );
    }

    #[test]
    fn display_overflow_coincide_textualmente_con_redis() {
        assert_eq!(
            EmberError::Overflow.to_string(),
            "increment or decrement would overflow"
        );
    }

    #[test]
    fn display_invalid_expire_time_usa_el_nombre_canonico() {
        let err = EmberError::InvalidExpireTime { command: "SET" };
        assert_eq!(err.to_string(), "invalid expire time in 'SET' command");
    }

    #[test]
    fn display_no_such_key_coincide_con_redis() {
        assert_eq!(EmberError::NoSuchKey.to_string(), "no such key");
    }

    #[test]
    fn display_offset_out_of_range_coincide_con_redis() {
        assert_eq!(
            EmberError::OffsetOutOfRange.to_string(),
            "offset is out of range"
        );
    }

    #[test]
    fn display_same_source_and_destination_coincide_con_redis() {
        assert_eq!(
            EmberError::SameSourceAndDestination.to_string(),
            "source and destination objects are the same"
        );
    }

    #[test]
    fn display_string_too_long_coincide_con_redis() {
        assert_eq!(
            EmberError::StringTooLong.to_string(),
            "string exceeds maximum allowed size (proto-max-bulk-len)"
        );
    }

    #[test]
    fn display_wrong_type_coincide_con_redis() {
        assert_eq!(
            EmberError::WrongType.to_string(),
            "Operation against a key holding the wrong kind of value"
        );
    }

    #[test]
    fn display_io_envuelve_el_error_de_io() {
        let io = std::io::Error::new(std::io::ErrorKind::BrokenPipe, "pipe roto");
        let err = EmberError::from(io);
        assert_eq!(err.to_string(), "io error: pipe roto");
    }

    #[test]
    fn io_se_convierte_con_el_operador_question_mark() {
        fn fallar() -> Result<(), EmberError> {
            Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "timeout"))?;
            Ok(())
        }
        assert!(matches!(fallar(), Err(EmberError::Io(_))));
    }

    #[test]
    fn source_es_none_en_variantes_sin_causa() {
        assert!(EmberError::Syntax.source().is_none());
        assert!(EmberError::NotAnInteger.source().is_none());
        assert!(EmberError::Overflow.source().is_none());
        assert!(EmberError::Protocol("x".to_string()).source().is_none());
        assert!(EmberError::WrongArity { command: "GET" }.source().is_none());
    }

    #[test]
    fn source_de_io_apunta_al_error_original() {
        let io = std::io::Error::new(std::io::ErrorKind::BrokenPipe, "pipe roto");
        let err = EmberError::Io(io);
        let causa = err.source();
        assert!(causa.is_some());
        assert_eq!(causa.map(|e| e.to_string()), Some("pipe roto".to_string()));
    }

    #[test]
    fn debug_incluye_el_nombre_de_la_variante() {
        assert!(format!("{:?}", EmberError::NotAnInteger).contains("NotAnInteger"));
        assert!(format!("{:?}", EmberError::Overflow).contains("Overflow"));
    }

    #[test]
    fn se_puede_manejar_como_dyn_error() {
        let err: Box<dyn Error> = Box::new(EmberError::Syntax);
        assert_eq!(err.to_string(), "syntax error");
    }

    #[test]
    fn io_tiene_error_kind_conservado() {
        let io = std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset");
        let err = EmberError::Io(io);
        assert!(
            matches!(err, EmberError::Io(ref inner) if inner.kind() == std::io::ErrorKind::ConnectionReset)
        );
    }
}
