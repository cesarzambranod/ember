//! Matcher de patrones glob, con la sintaxis de Redis.
//!
//! Redis filtra el keyspace con patrones glob: `SCAN ... MATCH <patron>` y
//! `KEYS <patron>`. El matcher vive en su propio modulo porque no conoce ni el
//! store ni el protocolo: solo sabe responder si un texto casa con un patron
//! (RF-09.10).
//!
//! La sintaxis es la de `stringmatchlen` de Redis:
//!
//! - `*` casa con cualquier secuencia de bytes, incluida la vacia.
//! - `?` casa con exactamente un byte.
//! - `[abc]`, `[^abc]` y `[a-z]` casan con un byte de la clase (o fuera de
//!   ella, con `^`).
//! - `\` escapa el byte siguiente.
//!
//! Todo lo demas es literal. La comparacion es **byte a byte**, como en Redis:
//! ni el patron ni el texto tienen que ser UTF-8 valido.
//!
//! El matcher es iterativo, con backtracking sobre el ultimo `*`: no recursiona,
//! asi que un patron adversario no puede agotar la pila (RNF-02.2).

/// Un patron glob compilado.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pattern {
    /// Los bytes del patron.
    bytes: Vec<u8>,
}

impl Pattern {
    /// Compila un patron a partir de sus bytes.
    pub fn new(patron: &[u8]) -> Self {
        Self {
            bytes: patron.to_vec(),
        }
    }

    /// Indica si el texto casa con el patron.
    pub fn coincide(&self, texto: &[u8]) -> bool {
        coincide(&self.bytes, texto)
    }
}

/// Indica si el texto casa con el patron.
///
/// Cuando una posicion no casa, el matcher vuelve al ultimo `*` e intenta
/// de nuevo desde el byte siguiente al que consumio. El `*` puede consuming
/// cero bytes, asi que el retroceso avanza de a uno.
fn coincide(patron: &[u8], texto: &[u8]) -> bool {
    let mut pi = 0usize;
    let mut ti = 0usize;
    // (indice del `*` en el patron, indice del texto donde arranco a casar)
    let mut estrella: Option<(usize, usize)> = None;

    while ti < texto.len() {
        if pi < patron.len() {
            match patron[pi] {
                b'*' => {
                    estrella = Some((pi, ti));
                    pi += 1;
                    continue;
                }
                b'?' => {
                    pi += 1;
                    ti += 1;
                    continue;
                }
                b'[' => {
                    if let Some(siguiente) = clase_coincide(patron, pi, texto[ti]) {
                        pi = siguiente;
                        ti += 1;
                        continue;
                    }
                }
                b'\\' if pi + 1 < patron.len() => {
                    if patron[pi + 1] == texto[ti] {
                        pi += 2;
                        ti += 1;
                        continue;
                    }
                }
                literal => {
                    if literal == texto[ti] {
                        pi += 1;
                        ti += 1;
                        continue;
                    }
                }
            }
        }

        // La posicion no casa: se vuelve al ultimo `*` y se avanza un byte.
        match estrella {
            Some((pos, desde)) => {
                pi = pos + 1;
                ti = desde + 1;
                estrella = Some((pos, desde + 1));
            }
            None => return false,
        }
    }

    // Al final del texto solo puede quedar una cola de `*`.
    while pi < patron.len() && patron[pi] == b'*' {
        pi += 1;
    }
    pi == patron.len()
}

/// Indica si un byte casa con la clase de caracteres que empieza en `inicio`.
///
/// Devuelve el indice del patron **despues** de la clase si el byte casa, o
/// `None` si no casa. La semantica es la de Redis: el `]` cierra la clase (una
/// clase vacia no casa con nada) y el `^` la niega.
fn clase_coincide(patron: &[u8], inicio: usize, byte: u8) -> Option<usize> {
    let mut pi = inicio + 1; // salta el `[`
    let mut largo = patron.len().saturating_sub(pi);
    let mut negado = false;
    if largo > 0 && patron[pi] == b'^' {
        negado = true;
        pi += 1;
        largo -= 1;
    }

    let mut casa = false;
    loop {
        if largo >= 2 && patron[pi] == b'\\' {
            pi += 1;
            largo -= 1;
            if patron[pi] == byte {
                casa = true;
            }
        } else if largo > 0 && patron[pi] == b']' {
            break;
        } else if largo == 0 {
            // Clase sin cerrar: se retrocede un byte y se termina la clase.
            pi = pi.saturating_sub(1);
            break;
        } else if largo >= 3 && patron[pi + 1] == b'-' {
            let desde = patron[pi];
            let hasta = patron[pi + 2];
            let (bajo, alto) = if desde > hasta {
                (hasta, desde)
            } else {
                (desde, hasta)
            };
            pi += 2;
            largo -= 2;
            if byte >= bajo && byte <= alto {
                casa = true;
            }
        } else if patron[pi] == byte {
            casa = true;
        }
        pi += 1;
        largo -= 1;
    }

    if negado {
        casa = !casa;
    }
    if casa {
        Some(pi + 1)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Indica si el texto casa con el patron.
    fn casa(patron: &str, texto: &str) -> bool {
        Pattern::new(patron.as_bytes()).coincide(texto.as_bytes())
    }

    #[test]
    fn un_patron_literal_casa_exactamente() {
        assert!(casa("abc", "abc"));
        assert!(!casa("abc", "abcd"));
        assert!(!casa("abc", "ab"));
        assert!(!casa("abc", "abd"));
    }

    #[test]
    fn el_asterisco_casa_con_cualquier_secuencia() {
        assert!(casa("*", ""));
        assert!(casa("*", "abc"));
        assert!(casa("h*llo", "hello"));
        assert!(casa("h*llo", "hllo"));
        assert!(casa("h*llo", "hella mundo llo"));
        assert!(!casa("h*llo", "hello mundo"));
    }

    #[test]
    fn el_signo_de_interrogacion_casa_con_un_byte() {
        assert!(casa("h?llo", "hello"));
        assert!(casa("h?llo", "hallo"));
        assert!(!casa("h?llo", "hllo"));
        assert!(!casa("h?llo", "heeello"));
    }

    #[test]
    fn la_clase_de_caracteres_casa_con_un_byte_de_la_clase() {
        assert!(casa("h[ae]llo", "hallo"));
        assert!(casa("h[ae]llo", "hello"));
        assert!(!casa("h[ae]llo", "hillo"));
    }

    #[test]
    fn la_clase_negada_casa_con_un_byte_fuera_de_la_clase() {
        assert!(casa("h[^e]llo", "hallo"));
        assert!(!casa("h[^e]llo", "hello"));
    }

    #[test]
    fn la_clase_acepta_rangos() {
        assert!(casa("h[a-z]llo", "hello"));
        assert!(casa("h[a-z]llo", "hzllo"));
        assert!(!casa("h[a-z]llo", "h0llo"));
    }

    #[test]
    fn el_escape_hace_literal_al_siguiente_byte() {
        assert!(casa("h?llo", "h?llo"));
        assert!(casa("h\\*llo", "h*llo"));
        assert!(!casa("h\\*llo", "hello"));
        assert!(casa("h\\[a]llo", "h[a]llo"));
    }

    #[test]
    fn una_clase_vacia_no_casa_con_nada() {
        assert!(!casa("[]", "anything"));
        assert!(!casa("h[]llo", "hallo"));
    }

    #[test]
    fn la_comparacion_es_byte_a_byte() {
        // El patron y el texto no tienen que ser UTF-8 validos.
        let patron = Pattern::new(&[b'k', 0xff, b'*']);
        assert!(patron.coincide(&[b'k', 0xff, b'a', b'b']));
        assert!(!patron.coincide(&[b'k', 0xfe, b'a']));
    }

    #[test]
    fn un_patron_adversario_no_agota_la_pila() {
        // Un patron con muchos `*` y una clase sin cerrar: el matcher es
        // iterativo, asi que no hay recursion que desbordar.
        let mut patron = vec![b'*'; 1000];
        patron.extend_from_slice(b"[a");
        let texto = vec![b'z'; 4096];
        assert!(!Pattern::new(&patron).coincide(&texto));
    }
}
