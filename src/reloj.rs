//! Reloj de pared: la hora del sistema, aislada.
//!
//! Este es el **unico** modulo de `src/` que lee la hora del sistema
//! (`SystemTime`). Existe por una razon puntual: los comandos de TTL
//! absoluto (`EXPIREAT`, `PEXPIREAT`, `EXPIRETIME`, `PEXPIRETIME`) hablan
//! en instantes Unix, y traducir un instante absoluto a un plazo relativo
//! exige conocer la hora del sistema una vez (design.md § 4.6).
//!
//! La expiracion, en si, sigue siendo **monotona**: el store guarda
//! `Instant`, no marcas de pared (RNF-02.4). La desviacion #23 documenta
//! esta excepcion y el barrido de invariantes la verifica: `SystemTime` solo
//! puede aparecer en este archivo.

use std::time::{SystemTime, UNIX_EPOCH};

/// La hora actual del sistema en milisegundos desde la epoca Unix.
///
/// Si el reloj del sistema esta antes de 1970, o el valor no cabe en un
/// `i64`, el resultado es 0: un instante absoluto invalido hace expirar la
/// clave, que es el resultado seguro.
pub fn unix_ahora_ms() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duracion) => i64::try_from(duracion.as_millis()).unwrap_or(i64::MAX),
        Err(_) => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unix_ahora_ms_esta_en_un_rango_razonable() {
        let ahora = unix_ahora_ms();
        // 2020-01-01 en milisegundos Unix.
        assert!(
            ahora > 1_577_836_800_000,
            "el reloj parece estar en el pasado: {ahora}"
        );
        // 2200-01-01: un margen amplio para el futuro.
        assert!(
            ahora < 7_258_118_400_000,
            "el reloj parece estar en el futuro: {ahora}"
        );
    }
}
