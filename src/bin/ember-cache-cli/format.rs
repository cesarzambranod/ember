//! La salida del cliente: el formato inline del `redis-cli`.
//!
//! Un bulk string se imprime como su texto, un entero como su numero y el bulk
//! nil como `(nil)`. Dentro de un array, el `redis-cli` distingue los
//! tipos: `"valor"`, `(integer) 5`, `(nil)`.

use ember::protocol::RespValue;

/// El byte de salto de linea, sin depender de un escape en el codigo.
pub const SALTO: &[u8] = &[10];

/// El valor de una respuesta en el formato inline del `redis-cli`.
///
/// Un array se imprime con una linea por elemento, sin salto final.
pub fn inline(valor: &RespValue) -> String {
    match valor {
        RespValue::Simple(texto) => texto.clone(),
        RespValue::Error(texto) => texto.clone(),
        RespValue::Integer(valor) => valor.to_string(),
        RespValue::Bulk(valor) => String::from_utf8_lossy(valor).into_owned(),
        RespValue::Nil | RespValue::Null => "(nil)".to_string(),
        RespValue::Array(elementos) => {
            let mut lineas: Vec<String> = Vec::with_capacity(elementos.len());
            for (indice, elemento) in elementos.iter().enumerate() {
                lineas.push(format!("{}) {}", indice + 1, en_array(elemento)));
            }
            lineas.join(&String::from_utf8_lossy(SALTO))
        }
    }
}

/// Un elemento de un array, con el formato del `redis-cli`.
pub fn en_array(valor: &RespValue) -> String {
    match valor {
        RespValue::Simple(texto) => texto.clone(),
        RespValue::Error(texto) => format!("(error) {texto}"),
        RespValue::Integer(valor) => format!("(integer) {valor}"),
        RespValue::Bulk(valor) => format!("\"{}\"", escapar(valor)),
        RespValue::Nil | RespValue::Null => "(nil)".to_string(),
        RespValue::Array(elementos) => {
            let mut partes: Vec<String> = Vec::with_capacity(elementos.len());
            for (indice, elemento) in elementos.iter().enumerate() {
                partes.push(format!("{}) {}", indice + 1, en_array(elemento)));
            }
            format!("({}) {}", partes.len(), partes.join(" "))
        }
    }
}

/// Escapa los bytes de un bulk string para imprimirlo entre comillas.
///
/// El backslash y la comilla se anteceden con un backslash; los controles
/// [`\n`, `\r`, `\t`] usan su letra y el resto, `\xNN`.
fn escapar(valor: &[u8]) -> String {
    let mut salida = String::with_capacity(valor.len());
    for &byte in valor {
        match byte {
            0x5c => {
                salida.push(char::from(0x5c));
                salida.push(char::from(0x5c));
            }
            0x22 => {
                salida.push(char::from(0x5c));
                salida.push(char::from(0x22));
            }
            0x0a => {
                salida.push(char::from(0x5c));
                salida.push('n');
            }
            0x0d => {
                salida.push(char::from(0x5c));
                salida.push('r');
            }
            0x09 => {
                salida.push(char::from(0x5c));
                salida.push('t');
            }
            0x20..=0x7e => salida.push(byte as char),
            _ => {
                salida.push(char::from(0x5c));
                salida.push('x');
                salida.push_str(&format!("{byte:02x}"));
            }
        }
    }
    salida
}
