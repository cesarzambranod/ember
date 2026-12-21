//! Framing RESP incremental y encoders de respuesta.
//!
//! El parser es **incremental**: se llama una vez por cada lectura del socket y
//! devuelve `Ok(None)` mientras el frame esté incompleto, sin
//! consumir ni un byte del buffer. Solo cuando el frame está completo consume
//! exactamente sus bytes con `split_to` (RF-01.3).
//!
//! Formato aceptado: array de bulk strings, `*<n>\r\n` seguido de `n` bulk strings
//! `$<len>\r\n<bytes>\r\n` (RF-01.1). No se aceptan comandos inline.
//!
//! No conoce el store ni la semántica de los comandos.

use bytes::{BufMut, Bytes, BytesMut};

use crate::error::EmberError;

/// Longitud máxima declarada de un bulk string (64 MiB).
///
/// Un bulk que declare más se rechaza **antes** de leer o reservar el payload
/// (RF-01.11).
pub const MAX_BULK_LEN: usize = 64 * 1024 * 1024;

/// Longitud maxima de una orden inline (64 KiB).
///
/// Es el equivalente del `PROTO_INLINE_MAX_SIZE` de Redis: una linea inline mas
/// larga es un error de protocolo (RF-01.16).
pub const MAX_INLINE_LEN: usize = 64 * 1024;

/// Longitud máxima de una línea de cabecera (`*<n>\r\n` o `$<len>\r\n`).
///
/// Es una salvaguarda de seguridad: sin ella, un cliente podría acumular
/// dígitos indefinidamente en el buffer esperando un `\r\n` que nunca llega.
const MAX_HEADER_LEN: usize = 64;

/// Codifica una simple string: `+<texto>\r\n`.
///
/// Con `"OK"` produce `+OK\r\n` (RF-01.8).
pub fn encode_simple_string(value: &str) -> Bytes {
    let mut out = BytesMut::with_capacity(value.len() + 3);
    out.put_u8(b'+');
    out.put_slice(value.as_bytes());
    out.put_slice(b"\r\n");
    out.freeze()
}

/// Codifica un bulk string: `$<len>\r\n<bytes>\r\n`.
///
/// El payload es binario seguro: se copia byte a byte, sin interpretación (RF-01.9).
pub fn encode_bulk(value: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(value.len() + 16);
    out.put_u8(b'$');
    push_u64(&mut out, value.len() as u64);
    out.put_slice(b"\r\n");
    out.put_slice(value);
    out.put_slice(b"\r\n");
    out.freeze()
}

/// Codifica un bulk nil: `$-1\r\n` (RF-01.8).
pub fn encode_bulk_nil() -> Bytes {
    Bytes::from_static(b"$-1\r\n")
}

/// Codifica un entero: `:<i64>\r\n` (RF-01.8).
pub fn encode_integer(value: i64) -> Bytes {
    let mut out = BytesMut::with_capacity(21);
    out.put_u8(b':');
    push_i64(&mut out, value);
    out.put_slice(b"\r\n");
    out.freeze()
}

/// Codifica un array de bulk strings: `*<n>\r\n` seguido de cada elemento.
///
/// Cada elemento es un bulk string o un bulk nil (`$-1\r\n`), como en el
/// `MGET` de Redis (RF-02.32).
pub fn encode_bulk_array(elementos: &[Option<Bytes>]) -> Bytes {
    let mut out = BytesMut::with_capacity(16 * elementos.len() + 16);
    out.put_u8(b'*');
    push_u64(&mut out, elementos.len() as u64);
    out.put_slice(b"\r\n");
    for elemento in elementos {
        match elemento {
            Some(valor) => {
                out.put_u8(b'$');
                push_u64(&mut out, valor.len() as u64);
                out.put_slice(b"\r\n");
                out.put_slice(valor);
                out.put_slice(b"\r\n");
            }
            None => out.put_slice(b"$-1\r\n"),
        }
    }
    out.freeze()
}

/// Codifica un array de bulk strings: `*<n>\r\n` seguido de cada elemento.
///
/// A diferencia de `encode_bulk_array`, ningun elemento es bulk nil: es el
/// encoder de `KEYS` y del lote de `SCAN` (RF-09.1, RF-09.5).
pub fn encode_bulk_strings(elementos: &[Bytes]) -> Bytes {
    let mut out = BytesMut::with_capacity(16 * elementos.len() + 16);
    out.put_u8(b'*');
    push_u64(&mut out, elementos.len() as u64);
    out.put_slice(b"\r\n");
    for elemento in elementos {
        out.put_u8(b'$');
        push_u64(&mut out, elemento.len() as u64);
        out.put_slice(b"\r\n");
        out.put_slice(elemento);
        out.put_slice(b"\r\n");
    }
    out.freeze()
}

/// Codifica un array de frames ya serializados: `*<n>\r\n` seguido de cada frame.
///
/// Es el encoder de la respuesta de `SCAN`: un array de dos elementos, el cursor
/// y el lote de claves (RF-09.1).
pub fn encode_array(frames: &[Bytes]) -> Bytes {
    let mut out = BytesMut::with_capacity(16 * frames.len() + 16);
    out.put_u8(b'*');
    push_u64(&mut out, frames.len() as u64);
    out.put_slice(b"\r\n");
    for frame in frames {
        out.put_slice(frame);
    }
    out.freeze()
}
/// Codifica un error: `-ERR <mensaje>\r\n` (RF-01.8).
pub fn encode_error(message: &str) -> Bytes {
    encode_error_con_codigo("ERR", message)
}

/// Codifica un error con su codigo: `-<codigo> <mensaje>\r\n`.
///
/// Redis usa `ERR` para casi todo, pero `WRONGTYPE` lleva su propio codigo
/// (RF-02.63, RNF-04.6).
pub fn encode_error_con_codigo(codigo: &str, mensaje: &str) -> Bytes {
    let mut out = BytesMut::with_capacity(codigo.len() + mensaje.len() + 8);
    out.put_slice(b"-");
    out.put_slice(codigo.as_bytes());
    out.put_slice(b" ");
    out.put_slice(mensaje.as_bytes());
    out.put_slice(b"\r\n");
    out.freeze()
}

/// Intenta parsear un array de bulk strings desde el principio del buffer.
///
/// - `Ok(None)`: el frame está incompleto; **no se consume nada** y el
///   llamador debe leer más bytes del socket (RF-01.2, RF-01.3).
/// - `Ok(Some(args))`: el frame estaba completo; se consumieron
///   exactamente sus bytes y el resto del buffer queda intacto.
/// - `Err`: el frame está malformado (RF-01.4, RF-01.5, RF-01.11).
///
/// Es el atajo que reserva un vector por llamada. El camino de la conexion
/// usa `Parser`, que reutiliza el vector entre comandos (RF-06.19).
pub fn try_parse_array_of_bulk_strings(
    buf: &mut BytesMut,
) -> Result<Option<Vec<Bytes>>, EmberError> {
    let mut elementos: Vec<(usize, usize)> = Vec::new();
    match scan_array(buf, &mut elementos)? {
        None => Ok(None),
        Some(consumed) => {
            let frame = buf.split_to(consumed).freeze();
            let args = elementos
                .into_iter()
                .map(|(start, len)| frame.slice(start..start + len))
                .collect();
            Ok(Some(args))
        }
    }
}

/// El resultado de intentar leer un comando del buffer de entrada.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ComandoLeido {
    /// Una orden completa: sus argumentos quedan en el parser (RF-06.19).
    Orden,
    /// Una linea inline en blanco: se ignora y no se responde (RF-01.15).
    Ignorar,
}

/// Parser de comandos con buffers reutilizados por conexion.
///
/// La conexion crea uno y lo reutiliza para todas sus ordenes: en el estado
/// estable, un comando no reserva memoria para sus argumentos (RF-06.19,
/// D-21).
///
/// Los argumentos del ultimo comando quedan en `args()`: valen hasta el
/// siguiente `try_parse`.
#[derive(Debug, Default)]
pub struct Parser {
    /// Los argumentos del ultimo comando parseado.
    args: Vec<Bytes>,
    /// Los offsets de los elementos del frame que se esta escaneando.
    elementos: Vec<(usize, usize)>,
    /// Los tokens de la linea inline que se esta parseando.
    tokens: Vec<Token>,
    /// Los bytes sin escapar de un argumento inline.
    scratch: Vec<u8>,
}

impl Parser {
    /// Un parser nuevo, sin buffers reservados.
    pub fn new() -> Self {
        Self::default()
    }

    /// Intenta leer un comando del buffer: un array RESP o una orden inline.
    ///
    /// El prefijo decide: `*` es un array RESP y cualquier otro byte es una
    /// orden inline (RF-01.4, RF-01.13). Un frame incompleto no consume nada.
    /// Los argumentos del comando quedan en `args()` (RF-06.19).
    pub fn try_parse(&mut self, buf: &mut BytesMut) -> Result<Option<ComandoLeido>, EmberError> {
        self.args.clear();
        match buf.first() {
            None => Ok(None),
            Some(b'*') => self.try_parse_array(buf),
            Some(_) => self.try_parse_inline(buf),
        }
    }

    /// Los argumentos del ultimo comando parseado.
    pub fn args(&self) -> &[Bytes] {
        &self.args
    }

    /// La capacidad del vector de argumentos.
    ///
    /// Permite observar que el vector se reutiliza: su capacidad no vuelve a
    /// cero entre comandos (RF-06.19).
    pub fn capacidad_de_argumentos(&self) -> usize {
        self.args.capacity()
    }

    /// Intenta leer un array RESP de bulk strings.
    ///
    /// Los argumentos son rebanadas del frame ya congelado: no se copian
    /// (RF-06.19).
    fn try_parse_array(&mut self, buf: &mut BytesMut) -> Result<Option<ComandoLeido>, EmberError> {
        let Some(consumed) = scan_array(buf, &mut self.elementos)? else {
            return Ok(None);
        };
        let frame = buf.split_to(consumed).freeze();
        for &(start, len) in &self.elementos {
            self.args.push(frame.slice(start..start + len));
        }
        Ok(Some(ComandoLeido::Orden))
    }

    /// Intenta leer una orden inline del buffer.
    ///
    /// La linea termina en `\n`; el `\r` anterior, si esta, es parte del
    /// terminador (RF-01.13). Una linea sin terminador todavia no consume nada
    /// (RF-01.17).
    fn try_parse_inline(&mut self, buf: &mut BytesMut) -> Result<Option<ComandoLeido>, EmberError> {
        let Some(fin) = buf.iter().position(|&byte| byte == b'\n') else {
            if buf.len() > MAX_INLINE_LEN {
                return Err(EmberError::Protocol(
                    "orden inline demasiado larga".to_string(),
                ));
            }
            return Ok(None);
        };
        if fin > MAX_INLINE_LEN {
            return Err(EmberError::Protocol(
                "orden inline demasiado larga".to_string(),
            ));
        }

        // La linea va del inicio del buffer hasta el salto de linea.
        let linea = buf.split_to(fin + 1).freeze();
        let fin_contenido = if fin > 0 && linea[fin - 1] == b'\r' {
            fin - 1
        } else {
            fin
        };

        partir_linea(
            &linea,
            fin_contenido,
            &mut self.tokens,
            &mut self.args,
            &mut self.scratch,
        )?;
        if self.args.is_empty() {
            // Una linea en blanco se ignora: no hay respuesta (RF-01.15).
            return Ok(Some(ComandoLeido::Ignorar));
        }
        Ok(Some(ComandoLeido::Orden))
    }
}

/// Un token de una linea inline: donde empieza, donde termina y si hay que
/// transformarlo.
#[derive(Debug, Clone, Copy)]
struct Token {
    /// El inicio del token en la linea.
    inicio: usize,
    /// El fin del token en la linea (excluido).
    fin: usize,
    /// Si el token trae comillas o escapes: hay que copiarlo.
    transformar: bool,
}

/// Parte una linea inline en sus argumentos.
///
/// Separa por blancos, admite argumentos entre comillas dobles y trata `\\` como
/// escape del byte siguiente (RF-01.14).
///
/// Un token sin comillas ni escapes es una rebanada de la linea: no reserva
/// memoria. Solo los tokens transformados se copian (RF-06.19).
fn partir_linea(
    linea: &Bytes,
    fin_contenido: usize,
    tokens: &mut Vec<Token>,
    args: &mut Vec<Bytes>,
    scratch: &mut Vec<u8>,
) -> Result<(), EmberError> {
    tokens.clear();
    let bytes = &linea[..fin_contenido];
    let mut en_cadena = false;
    let mut transformar = false;
    let mut inicio: Option<usize> = None;

    let mut indice = 0usize;
    while indice < bytes.len() {
        let byte = bytes[indice];
        if byte == b'\\' && indice + 1 < bytes.len() {
            // Escape: el byte siguiente es literal y no separa argumentos.
            inicio.get_or_insert(indice);
            transformar = true;
            indice += 2;
            continue;
        }
        if byte == b'"' {
            en_cadena = !en_cadena;
            inicio.get_or_insert(indice);
            transformar = true;
            indice += 1;
            continue;
        }
        if !en_cadena && (byte == b' ' || byte == b'\t') {
            if let Some(comienzo) = inicio.take() {
                tokens.push(Token {
                    inicio: comienzo,
                    fin: indice,
                    transformar,
                });
            }
            transformar = false;
            indice += 1;
            continue;
        }
        inicio.get_or_insert(indice);
        indice += 1;
    }

    if en_cadena {
        return Err(EmberError::Protocol(
            "comillas sin cerrar en la orden inline".to_string(),
        ));
    }
    if let Some(comienzo) = inicio {
        tokens.push(Token {
            inicio: comienzo,
            fin: bytes.len(),
            transformar,
        });
    }

    for token in tokens.iter() {
        if token.transformar {
            desescapar(&bytes[token.inicio..token.fin], scratch);
            args.push(Bytes::copy_from_slice(scratch));
        } else {
            args.push(linea.slice(token.inicio..token.fin));
        }
    }
    Ok(())
}

/// Copia un token inline en su forma sin escapar.
///
/// Las comillas se quitan y `\\` deja literal el byte siguiente (RF-01.14).
fn desescapar(bytes: &[u8], destino: &mut Vec<u8>) {
    destino.clear();
    let mut indice = 0usize;
    while indice < bytes.len() {
        let byte = bytes[indice];
        if byte == b'\\' && indice + 1 < bytes.len() {
            destino.push(bytes[indice + 1]);
            indice += 2;
            continue;
        }
        if byte != b'"' {
            destino.push(byte);
        }
        indice += 1;
    }
}
/// Escanea el frame al principio de `buf` sin modificarlo.
///
/// Devuelve `None` si falta parte del frame, para que el llamador pueda
/// seguir acumulando bytes. Los offsets de los elementos quedan en
/// `elementos`, que el llamador reutiliza entre comandos (RF-06.19).
fn scan_array(
    buf: &[u8],
    elementos: &mut Vec<(usize, usize)>,
) -> Result<Option<usize>, EmberError> {
    elementos.clear();
    if buf.is_empty() {
        return Ok(None);
    }
    if buf[0] != b'*' {
        return Err(EmberError::Protocol(format!(
            "prefijo desconocido: {}",
            describe_byte(buf[0])
        )));
    }

    let header_end = match find_crlf(buf, 1) {
        Some(pos) => pos,
        None => {
            if buf.len() - 1 > MAX_HEADER_LEN {
                return Err(EmberError::Protocol(
                    "cabecera de array demasiado larga".to_string(),
                ));
            }
            return Ok(None);
        }
    };
    if header_end - 1 > MAX_HEADER_LEN {
        return Err(EmberError::Protocol(
            "cabecera de array demasiado larga".to_string(),
        ));
    }

    let count = parse_count(&buf[1..header_end])?;
    let mut pos = header_end + 2;

    for index in 0..count {
        if pos >= buf.len() {
            return Ok(None);
        }
        if buf[pos] != b'$' {
            return Err(EmberError::Protocol(format!(
                "prefijo de elemento {index} desconocido: {}",
                describe_byte(buf[pos])
            )));
        }

        let element_end = match find_crlf(buf, pos + 1) {
            Some(found) => found,
            None => {
                if buf.len() - pos > MAX_HEADER_LEN {
                    return Err(EmberError::Protocol(
                        "cabecera de bulk string demasiado larga".to_string(),
                    ));
                }
                return Ok(None);
            }
        };
        if element_end - pos > MAX_HEADER_LEN {
            return Err(EmberError::Protocol(
                "cabecera de bulk string demasiado larga".to_string(),
            ));
        }

        let len = parse_count(&buf[pos + 1..element_end])?;
        if len > MAX_BULK_LEN as u64 {
            // Se rechaza antes de leer o reservar el payload (RF-01.11).
            return Err(EmberError::Protocol(format!(
                "bulk string demasiado largo: {len} bytes (maximo {MAX_BULK_LEN})"
            )));
        }

        let data_start = element_end + 2;
        let data_end = data_start + len as usize;
        if buf.len() < data_end + 2 {
            // Payload o terminador todavía incompletos.
            return Ok(None);
        }
        if &buf[data_end..data_end + 2] != b"\r\n" {
            return Err(EmberError::Protocol(
                "bulk string sin terminador CRLF".to_string(),
            ));
        }

        elementos.push((data_start, len as usize));
        pos = data_end + 2;
    }

    Ok(Some(pos))
}

/// Busca el inicio del `\r\n` a partir de `from`.
fn find_crlf(buf: &[u8], from: usize) -> Option<usize> {
    let mut index = from;
    while index + 1 < buf.len() {
        if buf[index] == b'\r' && buf[index + 1] == b'\n' {
            return Some(index);
        }
        index += 1;
    }
    None
}

/// Parsea la longitud decimal de una cabecera.
///
/// Rechaza longitud ausente, negativa, no numérica y fuera de rango (RF-01.4).
fn parse_count(digits: &[u8]) -> Result<u64, EmberError> {
    if digits.is_empty() {
        return Err(EmberError::Protocol("longitud ausente".to_string()));
    }
    if digits[0] == b'-' {
        return Err(EmberError::Protocol("longitud negativa".to_string()));
    }
    let mut value: u64 = 0;
    for &byte in digits {
        if !byte.is_ascii_digit() {
            return Err(EmberError::Protocol(format!(
                "longitud no numerica: {}",
                String::from_utf8_lossy(digits)
            )));
        }
        value = value
            .checked_mul(10)
            .and_then(|acc| acc.checked_add(u64::from(byte - b'0')))
            .ok_or_else(|| EmberError::Protocol("longitud fuera de rango".to_string()))?;
    }
    Ok(value)
}

/// Escribe un entero sin signo en decimal, sin reservar un `String` intermedio.
fn push_u64(buf: &mut BytesMut, mut value: u64) {
    let mut digits = [0u8; 20];
    let mut index = digits.len();
    loop {
        index -= 1;
        digits[index] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    buf.put_slice(&digits[index..]);
}

/// Escribe un entero con signo en decimal.
fn push_i64(buf: &mut BytesMut, value: i64) {
    if value < 0 {
        buf.put_u8(b'-');
    }
    push_u64(buf, value.unsigned_abs());
}

/// Describe un byte para los mensajes de error de protocolo.
fn describe_byte(byte: u8) -> String {
    if byte.is_ascii_graphic() {
        format!("'{}'", byte as char)
    } else {
        format!("0x{byte:02x}")
    }
}

/// Un valor de respuesta RESP, ya decodificado.
///
/// Es lo que el cliente de linea de comandos necesita para presentar la
/// respuesta de un servidor: los seis tipos que el protocolo puede devolver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RespValue {
    /// Simple string (`+OK`).
    Simple(String),
    /// Error del servidor (`-ERR ...`).
    Error(String),
    /// Entero (`:42`).
    Integer(i64),
    /// Bulk string, con el payload crudo.
    Bulk(Bytes),
    /// Bulk nil (`$-1`).
    Nil,
    /// Array de valores.
    Array(Vec<RespValue>),
    /// Null de array (`*-1`).
    Null,
}

/// Codifica un comando como array de bulk strings.
///
/// Es el frame que escribe un cliente: `*<n>\r\n` seguido de cada argumento como
/// bulk string. El payload es binario seguro (RF-01.9).
pub fn encode_command<T: AsRef<[u8]>>(args: &[T]) -> Bytes {
    let mut out = BytesMut::with_capacity(16 * args.len() + 16);
    out.put_u8(b'*');
    push_u64(&mut out, args.len() as u64);
    out.put_slice(b"\r\n");
    for arg in args {
        let payload = arg.as_ref();
        out.put_u8(b'$');
        push_u64(&mut out, payload.len() as u64);
        out.put_slice(b"\r\n");
        out.put_slice(payload);
        out.put_slice(b"\r\n");
    }
    out.freeze()
}

/// Intenta decodificar una respuesta RESP desde el principio del buffer.
///
/// - `Ok(None)`: la respuesta esta incompleta; **no se consume nada** y el
///   llamador debe leer mas bytes del socket.
/// - `Ok(Some((valor, frame)))`: la respuesta estaba completa; se consumieron
///   exactamente sus bytes y `frame` es el frame crudo, tal como lo emitio el
///   servidor.
/// - `Err`: la respuesta esta malformada.
///
/// Es el camino simetrico de `try_parse_array_of_bulk_strings`: uno lee
/// comandos, este lee respuestas (RF-08.1, RF-08.7).
pub fn try_parse_response(buf: &mut BytesMut) -> Result<Option<(RespValue, Bytes)>, EmberError> {
    match scan_response(buf)? {
        None => Ok(None),
        Some((consumed, nodo)) => {
            let frame = buf.split_to(consumed).freeze();
            let valor = build_value(&frame, &nodo);
            Ok(Some((valor, frame)))
        }
    }
}

/// Nodo de una respuesta, con la posicion del payload dentro del frame.
///
/// El payload no se copia: se reconstruye desde el frame ya congelado.
enum Nodo {
    /// Simple string, con el texto.
    Simple(String),
    /// Error, con el mensaje.
    Error(String),
    /// Entero.
    Integer(i64),
    /// Bulk string: inicio y largo del payload.
    Bulk {
        /// Inicio del payload en el frame.
        start: usize,
        /// Largo del payload.
        len: usize,
    },
    /// Bulk nil.
    Nil,
    /// Array de nodos.
    Array(Vec<Nodo>),
    /// Null de array.
    Null,
}

/// Escanea la respuesta al principio de `buf` sin modificarlo.
///
/// Devuelve `None` si falta parte de la respuesta.
fn scan_response(buf: &[u8]) -> Result<Option<(usize, Nodo)>, EmberError> {
    let Some((nodo, pos)) = scan_value(buf, 0)? else {
        return Ok(None);
    };
    Ok(Some((pos, nodo)))
}

/// Escanea un valor en `buf` desde `pos`.
///
/// Devuelve `None` si el valor esta incompleto.
fn scan_value(buf: &[u8], pos: usize) -> Result<Option<(Nodo, usize)>, EmberError> {
    if pos >= buf.len() {
        return Ok(None);
    }
    match buf[pos] {
        b'+' | b'-' => {
            let Some(fin) = find_crlf(buf, pos + 1) else {
                return Err(cabecera_incompleta(buf, pos));
            };
            let texto = String::from_utf8_lossy(&buf[pos + 1..fin]).into_owned();
            let nodo = if buf[pos] == b'+' {
                Nodo::Simple(texto)
            } else {
                Nodo::Error(texto)
            };
            Ok(Some((nodo, fin + 2)))
        }
        b':' => {
            let Some(fin) = find_crlf(buf, pos + 1) else {
                return Err(cabecera_incompleta(buf, pos));
            };
            let digitos = &buf[pos + 1..fin];
            let valor = parse_entero(digitos)?;
            Ok(Some((Nodo::Integer(valor), fin + 2)))
        }
        b'$' => {
            let Some(fin) = find_crlf(buf, pos + 1) else {
                return Err(cabecera_incompleta(buf, pos));
            };
            let len = parse_longitud(&buf[pos + 1..fin])?;
            if len < 0 {
                return Ok(Some((Nodo::Nil, fin + 2)));
            }
            if len > MAX_BULK_LEN as i64 {
                return Err(EmberError::Protocol(format!(
                    "bulk string demasiado largo: {len} bytes (maximo {MAX_BULK_LEN})"
                )));
            }
            let inicio = fin + 2;
            let fin_payload = inicio + len as usize;
            if buf.len() < fin_payload + 2 {
                // Payload o terminador todavia incompletos.
                return Ok(None);
            }
            if &buf[fin_payload..fin_payload + 2] != b"\r\n" {
                return Err(EmberError::Protocol(
                    "bulk string sin terminador CRLF".to_string(),
                ));
            }
            Ok(Some((
                Nodo::Bulk {
                    start: inicio,
                    len: len as usize,
                },
                fin_payload + 2,
            )))
        }
        b'*' => {
            let Some(fin) = find_crlf(buf, pos + 1) else {
                return Err(cabecera_incompleta(buf, pos));
            };
            let count = parse_longitud(&buf[pos + 1..fin])?;
            if count < 0 {
                return Ok(Some((Nodo::Null, fin + 2)));
            }
            let mut elementos = Vec::new();
            let mut cursor = fin + 2;
            for _ in 0..count {
                let Some((nodo, siguiente)) = scan_value(buf, cursor)? else {
                    return Ok(None);
                };
                elementos.push(nodo);
                cursor = siguiente;
            }
            Ok(Some((Nodo::Array(elementos), cursor)))
        }
        otro => Err(EmberError::Protocol(format!(
            "prefijo desconocido: {}",
            describe_byte(otro)
        ))),
    }
}

/// Construye el valor publico a partir del nodo y del frame congelado.
fn build_value(frame: &Bytes, nodo: &Nodo) -> RespValue {
    match nodo {
        Nodo::Simple(texto) => RespValue::Simple(texto.clone()),
        Nodo::Error(texto) => RespValue::Error(texto.clone()),
        Nodo::Integer(valor) => RespValue::Integer(*valor),
        Nodo::Bulk { start, len } => RespValue::Bulk(frame.slice(*start..*start + *len)),
        Nodo::Nil => RespValue::Nil,
        Nodo::Array(elementos) => RespValue::Array(
            elementos
                .iter()
                .map(|nodo| build_value(frame, nodo))
                .collect(),
        ),
        Nodo::Null => RespValue::Null,
    }
}

/// Error de protocolo para una cabecera que todavia no termino.
fn cabecera_incompleta(buf: &[u8], pos: usize) -> EmberError {
    if buf.len() - pos > MAX_HEADER_LEN {
        return EmberError::Protocol("cabecera demasiado larga".to_string());
    }
    EmberError::Protocol("cabecera sin CRLF".to_string())
}

/// Parsea el entero de una respuesta (`:42`).
fn parse_entero(digitos: &[u8]) -> Result<i64, EmberError> {
    let texto = std::str::from_utf8(digitos)
        .map_err(|_| EmberError::Protocol("entero no utf8".to_string()))?;
    texto
        .parse::<i64>()
        .map_err(|_| EmberError::Protocol(format!("entero no numerico: {texto}")))
}

/// Parsea la longitud de un bulk (`$5`) o de un array (`*2`).
///
/// A diferencia de `parse_count`, acepta el valor negativo del bulk nil
/// (`$-1`) y del array null (`*-1`).
fn parse_longitud(digitos: &[u8]) -> Result<i64, EmberError> {
    if digitos.is_empty() {
        return Err(EmberError::Protocol("longitud ausente".to_string()));
    }
    let texto = std::str::from_utf8(digitos)
        .map_err(|_| EmberError::Protocol("longitud no utf8".to_string()))?;
    texto
        .parse::<i64>()
        .map_err(|_| EmberError::Protocol(format!("longitud no numerica: {texto}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes_of(value: &Bytes) -> &[u8] {
        value.as_ref()
    }

    /// Parsea sobre un buffer propio y devuelve el resultado junto al buffer restante.
    fn parse(data: &[u8]) -> (Result<Option<Vec<Bytes>>, EmberError>, BytesMut) {
        let mut buf = BytesMut::from(data);
        let outcome = try_parse_array_of_bulk_strings(&mut buf);
        (outcome, buf)
    }

    fn args_of(data: &[u8]) -> Option<Vec<Vec<u8>>> {
        match parse(data).0 {
            Ok(Some(args)) => Some(args.iter().map(|arg| arg.to_vec()).collect()),
            _ => None,
        }
    }

    // ---------------------------------------------------------------- encoders

    #[test]
    fn encode_simple_string_devuelve_ok() {
        assert_eq!(bytes_of(&encode_simple_string("OK")), b"+OK\r\n");
    }

    #[test]
    fn encode_simple_string_devuelve_pong() {
        assert_eq!(bytes_of(&encode_simple_string("PONG")), b"+PONG\r\n");
    }

    #[test]
    fn encode_bulk_arma_longitud_y_payload() {
        assert_eq!(bytes_of(&encode_bulk(b"hello")), b"$5\r\nhello\r\n");
    }

    #[test]
    fn encode_bulk_vacio_arma_longitud_cero() {
        assert_eq!(bytes_of(&encode_bulk(b"")), b"$0\r\n\r\n");
    }

    #[test]
    fn encode_bulk_preserva_payload_no_utf8() {
        let payload = [0x00u8, 0xff, 0xfe, b'a'];
        let encoded = encode_bulk(&payload);
        assert_eq!(bytes_of(&encoded), b"$4\r\n\x00\xff\xfea\r\n");
    }

    #[test]
    fn encode_bulk_nil_devuelve_el_sentinel() {
        assert_eq!(bytes_of(&encode_bulk_nil()), b"$-1\r\n");
    }

    #[test]
    fn encode_integer_arma_el_signo() {
        assert_eq!(bytes_of(&encode_integer(42)), b":42\r\n");
        assert_eq!(bytes_of(&encode_integer(-7)), b":-7\r\n");
        assert_eq!(bytes_of(&encode_integer(0)), b":0\r\n");
    }

    #[test]
    fn encode_integer_soporta_los_extremos_de_i64() {
        assert_eq!(
            bytes_of(&encode_integer(i64::MAX)),
            b":9223372036854775807\r\n"
        );
        assert_eq!(
            bytes_of(&encode_integer(i64::MIN)),
            b":-9223372036854775808\r\n"
        );
    }

    #[test]
    fn encode_error_antepone_el_prefijo_err() {
        assert_eq!(
            bytes_of(&encode_error("unknown command 'foo'")),
            b"-ERR unknown command 'foo'\r\n"
        );
    }

    // ------------------------------------------------------- frames incompletos

    #[test]
    fn frame_incompleto_devuelve_none() {
        let (outcome, buf) = parse(b"*1\r\n");
        assert!(matches!(outcome, Ok(None)));
        assert_eq!(buf.as_ref(), b"*1\r\n");
    }

    #[test]
    fn payload_incompleto_devuelve_none_y_no_consume() {
        let (outcome, buf) = parse(b"*1\r\n$5\r\nab");
        assert!(matches!(outcome, Ok(None)));
        assert_eq!(buf.as_ref(), b"*1\r\n$5\r\nab");
    }

    #[test]
    fn terminador_final_incompleto_devuelve_none() {
        let (outcome, buf) = parse(b"*1\r\n$5\r\nhello\r");
        assert!(matches!(outcome, Ok(None)));
        assert_eq!(buf.as_ref(), b"*1\r\n$5\r\nhello\r");
    }

    #[test]
    fn segundo_elemento_ausente_devuelve_none() {
        let (outcome, buf) = parse(b"*2\r\n$1\r\na\r\n");
        assert!(matches!(outcome, Ok(None)));
        assert_eq!(buf.as_ref(), b"*2\r\n$1\r\na\r\n");
    }

    #[test]
    fn prefijo_solo_devuelve_none() {
        let (outcome, buf) = parse(b"*");
        assert!(matches!(outcome, Ok(None)));
        assert_eq!(buf.as_ref(), b"*");
    }

    // --------------------------------------------------------- frames completos

    #[test]
    fn parsea_array_de_un_elemento() {
        assert_eq!(
            args_of(b"*1\r\n$5\r\nhello\r\n"),
            Some(vec![b"hello".to_vec()])
        );
    }

    #[test]
    fn parsea_array_de_dos_elementos() {
        assert_eq!(
            args_of(b"*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n"),
            Some(vec![b"foo".to_vec(), b"bar".to_vec()])
        );
    }

    #[test]
    fn array_vacio_devuelve_lista_vacia() {
        let (outcome, buf) = parse(b"*0\r\n");
        assert!(matches!(outcome, Ok(Some(args)) if args.is_empty()));
        assert_eq!(buf.as_ref(), b"");
    }

    #[test]
    fn payload_binario_se_preserva_byte_a_byte() {
        let mut frame = Vec::from(&b"*1\r\n$4\r\n"[..]);
        frame.extend_from_slice(&[0x00, 0xff, 0x00, 0xfe]);
        frame.extend_from_slice(b"\r\n");
        assert_eq!(args_of(&frame), Some(vec![vec![0x00u8, 0xff, 0x00, 0xfe]]));
    }

    #[test]
    fn frame_completo_consume_exactamente_su_longitud() {
        let (outcome, buf) = parse(b"*1\r\n$5\r\nhello\r\n*1\r\n$1\r\na\r\n");
        assert!(matches!(outcome, Ok(Some(args)) if args.len() == 1));
        assert_eq!(buf.as_ref(), b"*1\r\n$1\r\na\r\n");
    }

    #[test]
    fn alimentacion_byte_a_byte_devuelve_el_frame_al_ultimo_byte() {
        let frame = b"*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n";
        let mut buf = BytesMut::new();
        for (index, byte) in frame.iter().enumerate() {
            buf.extend_from_slice(&[*byte]);
            let last = index + 1 == frame.len();
            let outcome = try_parse_array_of_bulk_strings(&mut buf);
            if last {
                assert!(matches!(outcome, Ok(Some(args)) if args.len() == 2));
                assert!(buf.is_empty());
            } else {
                assert!(matches!(outcome, Ok(None)));
                assert_eq!(buf.len(), index + 1);
            }
        }
    }

    // ---------------------------------------------------------- frames inválidos

    #[test]
    fn prefijo_desconocido_es_error() {
        let (outcome, _) = parse(b"+OK\r\n");
        assert!(matches!(outcome, Err(EmberError::Protocol(_))));
    }

    #[test]
    fn longitud_negativa_en_array_es_error() {
        let (outcome, _) = parse(b"*-1\r\n");
        assert!(matches!(outcome, Err(EmberError::Protocol(_))));
    }

    #[test]
    fn longitud_negativa_en_bulk_es_error() {
        let (outcome, _) = parse(b"*1\r\n$-5\r\n");
        assert!(matches!(outcome, Err(EmberError::Protocol(_))));
    }

    #[test]
    fn longitud_no_numerica_es_error() {
        let (outcome, _) = parse(b"*abc\r\n");
        assert!(matches!(outcome, Err(EmberError::Protocol(_))));
    }

    #[test]
    fn longitud_ausente_es_error() {
        let (outcome, _) = parse(b"*\r\n");
        assert!(matches!(outcome, Err(EmberError::Protocol(_))));
    }

    #[test]
    fn prefijo_de_elemento_desconocido_es_error() {
        let (outcome, _) = parse(b"*1\r\n:5\r\n");
        assert!(matches!(outcome, Err(EmberError::Protocol(_))));
    }

    #[test]
    fn bulk_sin_terminador_crlf_es_error() {
        let (outcome, _) = parse(b"*1\r\n$5\r\nhelloXX");
        assert!(matches!(outcome, Err(EmberError::Protocol(_))));
    }

    #[test]
    fn null_bulk_dentro_de_un_array_es_error() {
        let (outcome, _) = parse(b"*1\r\n$-1\r\n");
        assert!(matches!(outcome, Err(EmberError::Protocol(_))));
    }

    #[test]
    fn cabecera_demasiado_larga_es_error() {
        let mut frame = b"*".to_vec();
        frame.extend(std::iter::repeat_n(b'1', 100));
        frame.extend_from_slice(b"\r\n");
        let (outcome, _) = parse(&frame);
        assert!(matches!(outcome, Err(EmberError::Protocol(_))));
    }

    #[test]
    fn error_de_protocolo_no_consume_el_buffer() {
        let (outcome, buf) = parse(b"+OK\r\n");
        assert!(matches!(outcome, Err(EmberError::Protocol(_))));
        assert_eq!(buf.as_ref(), b"+OK\r\n");
    }

    // ------------------------------------------------------------ MAX_BULK_LEN

    #[test]
    fn bulk_mayor_que_max_bulk_len_es_error_inmediato() {
        // El payload no esta en el buffer: el error debe salir igual, sin leerlo.
        let (outcome, buf) = parse(b"*1\r\n$67108865\r\n");
        assert!(matches!(outcome, Err(EmberError::Protocol(_))));
        assert_eq!(buf.as_ref(), b"*1\r\n$67108865\r\n");
    }

    #[test]
    fn bulk_igual_a_max_bulk_len_no_es_error() {
        let (outcome, buf) = parse(b"*1\r\n$67108864\r\n");
        assert!(matches!(outcome, Ok(None)));
        assert_eq!(buf.as_ref(), b"*1\r\n$67108864\r\n");
    }

    #[test]
    fn max_bulk_len_es_64_mib() {
        assert_eq!(MAX_BULK_LEN, 64 * 1024 * 1024);
    }

    // ---------------------------------------------- decodificador de respuestas

    #[test]
    fn encode_command_arma_un_array_de_bulk_strings() {
        let comando = encode_command(&[b"PING".as_slice(), b"k".as_slice()]);
        assert_eq!(bytes_of(&comando), b"*2\r\n$4\r\nPING\r\n$1\r\nk\r\n");
    }

    #[test]
    fn try_parse_response_decodifica_cada_tipo() {
        let casos: Vec<(&[u8], RespValue)> = vec![
            (b"+OK\r\n", RespValue::Simple("OK".to_string())),
            (b"-ERR algo\r\n", RespValue::Error("ERR algo".to_string())),
            (b":42\r\n", RespValue::Integer(42)),
            (b":-1\r\n", RespValue::Integer(-1)),
            (
                b"$4\r\nhola\r\n",
                RespValue::Bulk(Bytes::from_static(b"hola")),
            ),
            (b"$-1\r\n", RespValue::Nil),
            (b"*-1\r\n", RespValue::Null),
            (
                b"*2\r\n$1\r\na\r\n$-1\r\n",
                RespValue::Array(vec![
                    RespValue::Bulk(Bytes::from_static(b"a")),
                    RespValue::Nil,
                ]),
            ),
        ];
        for (datos, esperado) in casos {
            let mut buf = BytesMut::from(datos);
            let (valor, _frame) = match try_parse_response(&mut buf) {
                Ok(Some(par)) => par,
                _ => panic!("no se decodifico {:?}", datos),
            };
            assert_eq!(valor, esperado);
            assert!(buf.is_empty(), "el frame deberia consumirse entero");
        }
    }

    #[test]
    fn try_parse_response_no_consume_nada_si_esta_incompleta() {
        let mut buf = BytesMut::from(&b"$5\r\nhol"[..]);
        assert!(matches!(try_parse_response(&mut buf), Ok(None)));
        assert_eq!(buf.len(), 7, "el buffer deberia quedar intacto");
    }

    #[test]
    fn try_parse_response_devuelve_el_frame_crudo() {
        let mut buf = BytesMut::from(&b"$1\r\nv\r\n"[..]);
        let (_valor, frame) = match try_parse_response(&mut buf) {
            Ok(Some(par)) => par,
            _ => panic!("no se decodifico"),
        };
        assert_eq!(frame.as_ref(), b"$1\r\nv\r\n");
    }

    #[test]
    fn try_parse_response_rechaza_un_prefijo_desconocido() {
        let mut buf = BytesMut::from(&b"?"[..]);
        assert!(matches!(
            try_parse_response(&mut buf),
            Err(EmberError::Protocol(_))
        ));
    }

    #[test]
    fn try_parse_response_rechaza_un_bulk_sin_terminador() {
        let mut buf = BytesMut::from(&b"$1\r\nxZZ"[..]);
        assert!(matches!(
            try_parse_response(&mut buf),
            Err(EmberError::Protocol(_))
        ));
    }

    // ------------------------------------------------------- comandos inline

    /// Parsea un comando con el parser y devuelve el resultado con los
    /// argumentos y el resto del buffer.
    fn parse_comando(
        data: &[u8],
    ) -> (
        Result<Option<ComandoLeido>, EmberError>,
        Vec<Vec<u8>>,
        BytesMut,
    ) {
        let mut buf = BytesMut::from(data);
        let mut parser = Parser::new();
        let outcome = parser.try_parse(&mut buf);
        let args = parser.args().iter().map(|arg| arg.to_vec()).collect();
        (outcome, args, buf)
    }

    /// Los argumentos de una orden inline parseada.
    fn argumentos_inline(data: &[u8]) -> Option<Vec<Vec<u8>>> {
        let (outcome, args, _) = parse_comando(data);
        match outcome {
            Ok(Some(ComandoLeido::Orden)) => Some(args),
            _ => None,
        }
    }

    #[test]
    fn una_orden_inline_se_parsea_en_sus_argumentos() {
        assert_eq!(argumentos_inline(b"PING\r\n"), Some(vec![b"PING".to_vec()]));
    }

    #[test]
    fn la_orden_inline_se_parte_en_argumentos() {
        assert_eq!(
            argumentos_inline(b"SET clave valor\r\n"),
            Some(vec![b"SET".to_vec(), b"clave".to_vec(), b"valor".to_vec()])
        );
    }

    #[test]
    fn una_orden_inline_incompleta_no_consume_nada() {
        let (outcome, _, buf) = parse_comando(b"PING");
        assert!(matches!(outcome, Ok(None)));
        assert_eq!(buf.as_ref(), b"PING");
    }

    #[test]
    fn una_linea_inline_en_blanco_se_ignora() {
        let (outcome, _, buf) = parse_comando(b"\r\n");
        assert!(matches!(outcome, Ok(Some(ComandoLeido::Ignorar))));
        assert!(buf.is_empty());
    }

    #[test]
    fn un_argumento_entre_comillas_conserva_los_blancos() {
        assert_eq!(
            argumentos_inline(b"SET \"clave con espacios\" valor\r\n"),
            Some(vec![
                b"SET".to_vec(),
                b"clave con espacios".to_vec(),
                b"valor".to_vec(),
            ])
        );
    }

    #[test]
    fn el_escape_hace_literal_al_siguiente_byte() {
        assert_eq!(
            argumentos_inline(b"SET clave\\ con\\ espacio valor\r\n"),
            Some(vec![
                b"SET".to_vec(),
                b"clave con espacio".to_vec(),
                b"valor".to_vec(),
            ])
        );
    }

    #[test]
    fn unas_comillas_sin_cerrar_son_un_error_de_protocolo() {
        let (outcome, _, _) = parse_comando(b"SET \"clave\r\n");
        assert!(matches!(outcome, Err(EmberError::Protocol(_))));
    }

    #[test]
    fn una_orden_inline_demasiado_larga_es_un_error_de_protocolo() {
        let mut buf = BytesMut::from(&vec![b'x'; MAX_INLINE_LEN + 2][..]);
        let mut parser = Parser::new();
        assert!(matches!(
            parser.try_parse(&mut buf),
            Err(EmberError::Protocol(_))
        ));
    }

    // ------------------------------------------------------ parser reutilizable

    /// Parsea una orden con el parser reutilizable y devuelve sus argumentos.
    fn parse_con_parser(parser: &mut Parser, data: &[u8]) -> Option<Vec<Vec<u8>>> {
        let mut buf = BytesMut::from(data);
        match parser.try_parse(&mut buf) {
            Ok(Some(ComandoLeido::Orden)) => {
                Some(parser.args().iter().map(|arg| arg.to_vec()).collect())
            }
            _ => None,
        }
    }

    #[test]
    fn el_parser_reutiliza_el_vector_de_argumentos() {
        let mut parser = Parser::new();

        // Una orden de cinco argumentos deja el vector con capacidad para cinco.
        let primero = parse_con_parser(
            &mut parser,
            b"*5\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\nd\r\n$1\r\ne\r\n",
        );
        assert_eq!(
            primero,
            Some(vec![
                b"a".to_vec(),
                b"b".to_vec(),
                b"c".to_vec(),
                b"d".to_vec(),
                b"e".to_vec()
            ])
        );
        let capacidad = parser.capacidad_de_argumentos();
        assert!(
            capacidad >= 5,
            "el vector deberia tener capacidad para cinco"
        );

        // Una orden mas corta no vuelve a cero la capacidad: el vector se
        // reutiliza y el comando no reserva memoria para sus argumentos
        // (RF-06.19).
        let segundo = parse_con_parser(&mut parser, b"*2\r\n$1\r\na\r\n$1\r\nb\r\n");
        assert_eq!(segundo, Some(vec![b"a".to_vec(), b"b".to_vec()]));
        assert_eq!(
            parser.capacidad_de_argumentos(),
            capacidad,
            "el vector de argumentos deberia reutilizarse (RF-06.19)"
        );
    }

    #[test]
    fn los_argumentos_del_parser_no_son_del_comando_anterior() {
        let mut parser = Parser::new();
        let _ = parse_con_parser(
            &mut parser,
            b"*3\r\n$3\r\nfoo\r\n$3\r\nbar\r\n$3\r\nbaz\r\n",
        );
        let segundo = parse_con_parser(&mut parser, b"*1\r\n$4\r\nPING\r\n");
        assert_eq!(segundo, Some(vec![b"PING".to_vec()]));
        assert_eq!(parser.args().len(), 1);
    }

    #[test]
    fn el_dispatcher_parte_un_array_resp_como_antes() {
        let (outcome, _, _) = parse_comando(b"*1\r\n$4\r\nPING\r\n");
        assert_eq!(
            argumentos_inline(b"*1\r\n$4\r\nPING\r\n"),
            Some(vec![b"PING".to_vec()])
        );
        assert!(matches!(outcome, Ok(Some(ComandoLeido::Orden))));
    }
}
