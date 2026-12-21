//! Autenticacion del servidor: la credencial y el estado de una conexion.
//!
//! La credencial es del **servidor** —la contrasena de `requirepass`— y el
//! estado es **de la conexion**: un cliente se autentica una vez y la conexion
//! queda habilitada mientras viva (RF-06.21 … RF-06.24, D-22, D-23).
//!
//! El gate vive aqui y no en el store: el store es el keyspace, y una
//! contrasena no es ni una clave ni un valor.

use bytes::Bytes;

use crate::protocol::{encode_error, encode_error_con_codigo, encode_simple_string};

/// La credencial del servidor: la contrasena de `requirepass`.
///
/// Sin contrasena, el servidor no exige autenticacion: es el estado por
/// defecto de un servidor de loopback (RF-06.21).
#[derive(Debug, Clone, Default)]
pub struct Credencial {
    /// La contrasena configurada, si la hay.
    password: Option<String>,
}

impl Credencial {
    /// La credencial del servidor.
    pub fn new(password: Option<String>) -> Self {
        Credencial { password }
    }

    /// Si el servidor exige autenticacion.
    pub fn exige_autenticacion(&self) -> bool {
        self.password.is_some()
    }

    /// Compara una candidata con la contrasena del servidor.
    ///
    /// La comparacion no sale por el camino rapido del `==`: acumula las
    /// diferencias para que el prefijo correcto no se filtre por temporizacion
    /// (D-24, RNF-02.7).
    pub fn coincide(&self, candidata: &[u8]) -> bool {
        let Some(password) = self.password.as_deref() else {
            return false;
        };
        comparar(password.as_bytes(), candidata)
    }
}

/// Compara dos byte sin el camino rapido del `==`.
///
/// La longitud se sigue filtrando —como en la mayoria de las
/// implementaciones—, lo que no se filtra es cuantos bytes del prefijo
/// coinciden (RNF-02.7).
fn comparar(a: &[u8], b: &[u8]) -> bool {
    let mut diferencias = a.len() ^ b.len();
    let comunes = a.len().min(b.len());
    for indice in 0..comunes {
        diferencias |= usize::from(a[indice] ^ b[indice]);
    }
    diferencias == 0
}

/// El estado de autenticacion de una conexion.
#[derive(Debug, Clone, Copy, Default)]
pub struct Sesion {
    /// Si la conexion ya se autentico.
    autenticado: bool,
}

impl Sesion {
    /// Una sesion sin autenticar.
    pub fn new() -> Self {
        Sesion { autenticado: false }
    }

    /// Si la conexion esta autenticada.
    pub fn esta_autenticada(&self) -> bool {
        self.autenticado
    }

    /// Marca la sesion como autenticada.
    pub fn autenticar(&mut self) {
        self.autenticado = true;
    }
}

/// Que responde la conexion a un comando, segun su estado de autenticacion.
///
/// `None` significa "ejecuta el comando"; `Some(frame)` es la respuesta que
/// va en su lugar, y el comando no se ejecuta (RF-06.22 … RF-06.24).
pub fn decidir(
    credencial: &Credencial,
    sesion: &mut Sesion,
    nombre: &[u8],
    argumentos: &[Bytes],
) -> Option<Bytes> {
    if !nombre.eq_ignore_ascii_case(b"AUTH") {
        if credencial.exige_autenticacion() && !sesion.esta_autenticada() {
            return Some(encode_error_con_codigo(
                "NOAUTH",
                "Authentication required.",
            ));
        }
        return None;
    }

    // La aridad se valida antes que la credencial (RF-06.24).
    let [password] = argumentos else {
        return Some(encode_error("wrong number of arguments for 'AUTH' command"));
    };
    if !credencial.exige_autenticacion() {
        return Some(encode_error(
            "Client sent AUTH, but no password is set. Did you mean AUTH <username> <password>?",
        ));
    }
    if credencial.coincide(password) {
        sesion.autenticar();
        Some(encode_simple_string("OK"))
    } else {
        Some(encode_error("invalid password"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::protocol::{encode_error, encode_error_con_codigo, encode_simple_string};

    fn credencial(password: &str) -> Credencial {
        Credencial::new(Some(password.to_string()))
    }

    /// Los argumentos de una orden, como los arma el parser.
    fn argumentos(partes: &[&'static [u8]]) -> Vec<Bytes> {
        partes.iter().map(|p| Bytes::from_static(p)).collect()
    }

    #[test]
    fn sin_contrasena_no_se_exige_autenticacion() {
        let credencial = Credencial::new(None);
        assert!(!credencial.exige_autenticacion());
    }

    #[test]
    fn con_contrasena_se_exige_autenticacion() {
        assert!(credencial("secreto").exige_autenticacion());
    }

    #[test]
    fn la_comparacion_acepta_solo_la_contrasena_correcta() {
        let credencial = credencial("secreto");
        assert!(credencial.coincide(b"secreto"));
        assert!(!credencial.coincide(b"secretoX"));
        assert!(!credencial.coincide(b"secret"));
        assert!(!credencial.coincide(b""));
        assert!(!credencial.coincide(b"otro"));
    }

    #[test]
    fn sin_contrasena_ninguna_candidata_coincide() {
        assert!(!Credencial::new(None).coincide(b"secreto"));
    }

    #[test]
    fn la_comparacion_acumula_diferencias() {
        assert!(comparar(b"secreto", b"secreto"));
        assert!(!comparar(b"secreto", b"secretoX"));
        assert!(!comparar(b"secreto", b"secret"));
        assert!(!comparar(b"secreto", b""));
        assert!(!comparar(b"", b"secreto"));
        assert!(comparar(b"", b""));
    }

    #[test]
    fn un_comando_sin_autenticar_recibe_noauth() {
        let credencial = credencial("secreto");
        let mut sesion = Sesion::new();
        let frame = decidir(&credencial, &mut sesion, b"GET", &argumentos(&[b"k"]));
        assert_eq!(
            frame,
            Some(encode_error_con_codigo(
                "NOAUTH",
                "Authentication required."
            ))
        );
        assert!(!sesion.esta_autenticada());
    }

    #[test]
    fn auth_con_la_contrasena_correcta_autentica_la_conexion() {
        let credencial = credencial("secreto");
        let mut sesion = Sesion::new();
        let frame = decidir(
            &credencial,
            &mut sesion,
            b"AUTH",
            &argumentos(&[b"secreto"]),
        );
        assert_eq!(frame, Some(encode_simple_string("OK")));
        assert!(sesion.esta_autenticada());
    }

    #[test]
    fn auth_con_la_contrasena_incorrecta_no_autentica() {
        let credencial = credencial("secreto");
        let mut sesion = Sesion::new();
        let frame = decidir(&credencial, &mut sesion, b"AUTH", &argumentos(&[b"mal"]));
        assert_eq!(frame, Some(encode_error("invalid password")));
        assert!(!sesion.esta_autenticada());
    }

    #[test]
    fn auth_es_case_insensitive() {
        let credencial = credencial("secreto");
        let mut sesion = Sesion::new();
        let frame = decidir(
            &credencial,
            &mut sesion,
            b"auth",
            &argumentos(&[b"secreto"]),
        );
        assert_eq!(frame, Some(encode_simple_string("OK")));
        assert!(sesion.esta_autenticada());
    }

    #[test]
    fn auth_sin_contrasena_configurada_avisa_que_no_hay_contrasena() {
        let credencial = Credencial::new(None);
        let mut sesion = Sesion::new();
        let frame = decidir(
            &credencial,
            &mut sesion,
            b"AUTH",
            &argumentos(&[b"secreto"]),
        );
        assert_eq!(
            frame,
            Some(encode_error(
                "Client sent AUTH, but no password is set. Did you mean AUTH <username> <password>?"
            ))
        );
        assert!(!sesion.esta_autenticada());
    }

    #[test]
    fn auth_con_arity_incorrecta_es_error_de_arity() {
        let credencial = credencial("secreto");
        let mut sesion = Sesion::new();
        let sin_argumentos = decidir(&credencial, &mut sesion, b"AUTH", &argumentos(&[]));
        assert_eq!(
            sin_argumentos,
            Some(encode_error("wrong number of arguments for 'AUTH' command"))
        );
        let con_dos = decidir(
            &credencial,
            &mut sesion,
            b"AUTH",
            &argumentos(&[b"secreto", b"extra"]),
        );
        assert_eq!(
            con_dos,
            Some(encode_error("wrong number of arguments for 'AUTH' command"))
        );
        assert!(!sesion.esta_autenticada());
    }

    #[test]
    fn despues_de_autenticar_los_comandos_pasan() {
        let credencial = credencial("secreto");
        let mut sesion = Sesion::new();
        let _ = decidir(
            &credencial,
            &mut sesion,
            b"AUTH",
            &argumentos(&[b"secreto"]),
        );
        let frame = decidir(&credencial, &mut sesion, b"GET", &argumentos(&[b"k"]));
        assert!(frame.is_none(), "el comando deberia ejecutarse");
    }

    #[test]
    fn sin_contrasena_los_comandos_pasan_sin_auth() {
        let credencial = Credencial::new(None);
        let mut sesion = Sesion::new();
        let frame = decidir(&credencial, &mut sesion, b"GET", &argumentos(&[b"k"]));
        assert!(frame.is_none(), "el comando deberia ejecutarse");
    }
}
