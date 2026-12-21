//! Barrido de invariantes del MVP.
//!
//! Los invariantes que no se pueden observar desde el comportamiento —un lock
//! global, un $unwrap$ en runtime, una dependencia de más— se verifican de
//! forma **estructural** sobre el código fuente (RF-03.3, RF-03.8, RNF-01.1,
//! RNF-01.2, RNF-02.1, RNF-02.3, RNF-02.4, RNF-02.6).
//!
//! El filtro que separa el código de runtime del de tests es textual y
//! aproximado: corta en el primer $#[cfg(test)]$. La revisión del diff sigue
//! siendo la verificación real de RNF-02.1; este test es la red de seguridad.

use std::fs;
use std::path::{Path, PathBuf};

/// La raíz del crate.
fn raiz() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// Los archivos de $src/$, en orden estable.
///
/// El recorrido es **recursivo**: con el cliente de linea de comandos hay
/// codigo de runtime dentro de $src/bin/$, y ese codigo tiene que cumplir los
/// mismos invariantes que el resto (RNF-02.1).
fn fuentes() -> Vec<PathBuf> {
    let mut archivos = Vec::new();
    collect(&raiz().join("src"), &mut archivos);
    archivos.sort();
    archivos
}

/// Agrega al vector los archivos .rs de un directorio y de sus subdirectorios.
fn collect(directorio: &Path, archivos: &mut Vec<PathBuf>) {
    let Ok(entradas) = fs::read_dir(directorio) else {
        return;
    };
    for entrada in entradas.flatten() {
        let ruta = entrada.path();
        if ruta.is_dir() {
            collect(&ruta, archivos);
        } else if ruta.extension().is_some_and(|extension| extension == "rs") {
            archivos.push(ruta);
        }
    }
}

/// Los puntos de entrada del crate: la biblioteca, el servidor y el cliente.
///
/// Cada uno tiene que prohibir el codigo inseguro (RNF-02.3).
fn puntos_de_entrada() -> Vec<PathBuf> {
    let src = raiz().join("src");
    let mut puntos = vec![src.join("lib.rs"), src.join("main.rs")];
    let Ok(entradas) = fs::read_dir(src.join("bin")) else {
        return puntos;
    };
    for entrada in entradas.flatten() {
        let ruta = entrada.path();
        if ruta.is_dir() {
            let main = ruta.join("main.rs");
            if main.exists() {
                puntos.push(main);
            }
        } else if ruta.extension().is_some_and(|extension| extension == "rs") {
            puntos.push(ruta);
        }
    }
    puntos
}

/// El contenido de un archivo.
fn leer(ruta: &Path) -> String {
    fs::read_to_string(ruta).unwrap_or_else(|err| panic!("no se pudo leer {ruta:?}: {err}"))
}

/// El código de runtime de un archivo: sin el módulo de tests.
///
/// Corta en el primer $#[cfg(test)]$: es aproximado, pero los módulos de
/// tests están al final de cada archivo.
fn runtime(codigo: &str) -> String {
    let sin_tests = match codigo.find("#[cfg(test)]") {
        Some(pos) => &codigo[..pos],
        None => codigo,
    };
    sin_comentarios(sin_tests)
}

/// El código sin los comentarios de línea.
///
/// Los comentarios se quitan porque describen los invariantes (a veces con la
/// palabra prohibida) y no son código.
fn sin_comentarios(codigo: &str) -> String {
    codigo
        .lines()
        .map(|linea| match linea.find("//") {
            Some(pos) => &linea[..pos],
            None => linea,
        })
        .collect::<Vec<&str>>()
        .join("\n")
}

/// El nombre del archivo, para los mensajes de error.
fn nombre(ruta: &Path) -> String {
    ruta.file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_default()
}

// ------------------------------------------------------ RNF-02.1 sin panic

#[test]
fn el_codigo_de_runtime_no_usa_unwrap_expect_ni_panic() {
    for ruta in fuentes() {
        let codigo = leer(&ruta);
        let runtime = runtime(&codigo);
        for prohibido in [".unwrap()", ".expect(", "panic!("] {
            assert!(
                !runtime.contains(prohibido),
                "{}({}) usa {prohibido} en runtime (RNF-02.1)",
                nombre(&ruta),
                ruta.display()
            );
        }
    }
}

// --------------------------------------------------- RNF-02.4 tiempo monotónico

#[test]
fn el_reloj_de_pared_esta_aislado() {
    // RNF-02.4 (amendado en H17, desviacion #23): la expiracion es monotona
    // (`Instant`), pero los comandos de TTL absoluto necesitan la hora del
    // sistema. La excepcion es **una sola lectura**, aislada en `src/reloj.rs`:
    // ningun otro modulo puede mencionar `SystemTime`, y este solo puede
    // mencionarlo una vez (el `use`).
    let modulo_reloj = raiz().join("src").join("reloj.rs");
    assert!(
        modulo_reloj.exists(),
        "falta src/reloj.rs: el reloj de pared tiene que estar aislado"
    );
    for ruta in fuentes() {
        let codigo = leer(&ruta);
        let runtime = runtime(&codigo);
        if ruta == modulo_reloj {
            // Una sola lectura del reloj de pared en todo el crate.
            let lecturas = runtime.matches("SystemTime::now()").count();
            assert!(
                lecturas == 1,
                "src/reloj.rs hace {lecturas} lecturas del reloj de pared: la excepcion es de una (RNF-02.4)"
            );
            continue;
        }
        assert!(
            !runtime.contains("SystemTime"),
            "{}({}) usa SystemTime: el reloj de pared vive solo en src/reloj.rs (RNF-02.4)",
            nombre(&ruta),
            ruta.display()
        );
    }
}

// ------------------------------ RNF-01.1 / RNF-01.2 sin lock global

#[test]
fn el_unico_lock_es_el_del_shard() {
    for ruta in fuentes() {
        let codigo = leer(&ruta);
        let runtime = runtime(&codigo);
        assert!(
            !runtime.contains("RwLock"),
            "{}({}) usa RwLock: el store usa Mutex por shard (RNF-01.1)",
            nombre(&ruta),
            ruta.display()
        );
        // Todos los tipos de lock que aparecen son el del shard.
        let mut inicio = 0;
        while let Some(pos) = runtime[inicio..].find("Mutex<") {
            let pos = inicio + pos;
            let fin = runtime[pos..]
                .find('>')
                .map(|fin| pos + fin)
                .unwrap_or(runtime.len());
            let tipo = &runtime[pos..fin];
            assert_eq!(
                tipo,
                "Mutex<Shard",
                "{}({}) declara {tipo}: solo existe el lock del shard (RF-03.3, RNF-01.1)",
                nombre(&ruta),
                ruta.display()
            );
            inicio = fin;
        }
    }
}

#[test]
fn no_hay_un_lock_global_estatico() {
    for ruta in fuentes() {
        let codigo = leer(&ruta);
        let runtime = runtime(&codigo);
        for linea in runtime.lines() {
            let linea = linea.trim();
            if linea.starts_with("static ") {
                assert!(
                    !linea.contains("Mutex") && !linea.contains("RwLock"),
                    "{}({}) declara un lock global: {linea} (RNF-01.1)",
                    nombre(&ruta),
                    ruta.display()
                );
            }
        }
    }
}

// ------------------------------------- ningún .await en la sección crítica

#[test]
fn el_store_no_tiene_await() {
    // El store es sincrónico: sus secciones críticas no pueden esperar
    // (D-1, D-2). Si alguna vez apareciera un .await, el lock se mantendría
    // cruzado.
    let ruta = raiz().join("src").join("store.rs");
    let codigo = leer(&ruta);
    let runtime = runtime(&codigo);
    assert!(
        !runtime.contains(".await"),
        "store.rs tiene un .await en runtime: el lock se cruzaría (D-1, D-2)"
    );
}

// --------------------------------------------------- RF-03.8 sin eviction

#[test]
fn no_hay_limite_de_memoria_ni_eviction() {
    // En v0.1 no hay techo de memoria ni política de eviction (L-4).
    for ruta in fuentes() {
        let codigo = leer(&ruta);
        let runtime = runtime(&codigo).to_lowercase();
        for prohibido in ["maxmemory", "evict", "lru", "max_memory"] {
            assert!(
                !runtime.contains(prohibido),
                "{}({}) menciona {prohibido}: en v0.1 no hay límite de memoria (L-4)",
                nombre(&ruta),
                ruta.display()
            );
        }
    }
}

// --------------------------------------------- RNF-02.6 dependencias justas

#[test]
fn las_dependencias_de_runtime_son_exactamente_las_cuatro() {
    let manifiesto = leer(&raiz().join("Cargo.toml"));
    let dependencias = seccion(&manifiesto, "[dependencies]");
    let nombres: Vec<String> = dependencias
        .lines()
        .filter_map(|linea| {
            let linea = linea.trim();
            if linea.is_empty() || linea.starts_with('#') || linea.starts_with('[') {
                return None;
            }
            linea
                .split_once('=')
                .map(|(nombre, _)| nombre.trim().to_string())
        })
        .collect();
    assert_eq!(
        nombres,
        vec!["bytes", "thiserror", "tokio", "tokio-util"],
        "las dependencias de runtime cambiaron (RNF-02.6)"
    );
}

/// El cuerpo de una sección del manifiesto.
fn seccion<'a>(manifiesto: &'a str, encabezado: &str) -> &'a str {
    let inicio = manifiesto
        .find(encabezado)
        .unwrap_or_else(|| panic!("el manifiesto no tiene {encabezado}"));
    let resto = &manifiesto[inicio + encabezado.len()..];
    let fin = resto.find("\n[").map(|fin| fin + 1).unwrap_or(resto.len());
    &resto[..fin]
}

// ------------------------------------------------- RNF-02.3 sin unsafe

#[test]
fn todos_los_puntos_de_entrada_prohiben_unsafe() {
    for ruta in puntos_de_entrada() {
        let codigo = leer(&ruta);
        assert!(
            codigo.contains("#![forbid(unsafe_code)]"),
            "{} no prohibe unsafe_code (RNF-02.3)",
            nombre(&ruta)
        );
    }
}
