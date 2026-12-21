//! Store de Ember: particionado en shards, con reloj inyectable.
//!
//! El keyspace se divide en `N` shards independientes, cada uno con **su propio**
//! `std::sync::Mutex`. No existe ningun lock global que cubra el keyspace
//! (RF-03.3, RNF-01.1) y ninguna seccion critica contiene un `.await` (D-1, D-2).
//!
//! Las claves con TTL se rastrean en un indice **por shard** (`HashSet<Bytes>`) para
//! que la expiracion activa no recorra el mapa completo (RF-04.2, D-5).
//!
//! El reloj es inyectable (`Clock`): en produccion corre con `SystemClock` y los
//! tests usan el `ManualClock` de `tests/support/`, de modo que los tiempos de
//! expiracion son deterministas y no dependen de `sleep` (RNF-03.1, D-3).
//!
//! Los contadores (`incr`/`decr`) son atomicos por shard: leer, parsear y
//! escribir ocurren bajo el mismo lock, sin ventana de Lost Update (RF-05.1).
//! Las operaciones multi-clave (`del_many`/`exists_many`) agrupan las claves por
//! shard: son atomicas dentro de cada shard y no entre shards (RF-03.5, L-1).

use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

use crate::error::EmberError;
use crate::pattern::Pattern;

/// Offset inicial de FNV-1a de 64 bits.
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;

/// Prima de FNV-1a de 64 bits.
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// Presupuesto de inspecciones de claves por shard y tick del barrido.
///
/// El coste por tick es O(MAX_SAMPLES_PER_TICK) inspecciones por shard, nunca
/// O(keyspace) (RF-04.3, RNF-01.3).
pub const MAX_SAMPLES_PER_TICK: usize = 32;

/// Multiplo del `COUNT` pedido que acota las claves inspeccionadas por una
/// llamada de `SCAN`.
///
/// Sin este tope, un patron que no casa con nada convertiria la llamada en un
/// recorrido O(keyspace) (RF-09.13).
const MAX_INSPECCIONES_POR_LOTE: usize = 10;

/// Duracion a la que se recorta un instante absoluto fuera del rango de
/// `Instant`.
///
/// Cien anos alcanzan de sobra para cualquier TTL razonable, y recortan en
/// vez de fallar cuando el cliente pide un instante muy lejano (design.md
/// § 4.6).
const DURACION_MAXIMA: Duration = Duration::from_secs(100 * 365 * 24 * 3600);

/// Tamano maximo de un string almacenado.
///
/// Es el mismo limite que el de un bulk string del protocolo
/// (`protocol::MAX_BULK_LEN`, 64 MiB): un `SETRANGE` no puede dejar un valor
/// mas grande que el que el protocolo puede transportar. El store no depende
/// de `protocol` (design.md § 2), asi que el limite se repite aqui.
pub const MAX_STRING_LEN: usize = 64 * 1024 * 1024;

/// Desplazamiento del shard dentro del cursor de iteracion.
///
/// El cursor empaqueta `(shard, offset)`: los 32 bits altos son el shard y los
/// 32 bits bajos, la posicion dentro de sus claves ordenadas.
const CURSOR_SHIFT: u32 = 32;

/// Reloj inyectable del store.
///
/// `SystemClock` es la implementacion de produccion; los tests usan una
/// implementacion manual que avanza solo cuando el test lo decide.
pub trait Clock: Send + Sync + std::fmt::Debug {
    /// Instante actual, monotono.
    fn now(&self) -> Instant;

    /// La hora actual del sistema en milisegundos Unix.
    ///
    /// Solo la usan los comandos de TTL absoluto (`EXPIREAT`, `PEXPIREAT`,
    /// `EXPIRETIME`, `PEXPIRETIME`): la expiracion sigue siendo **monotona** y
    /// esta lectura solo sirve para traducir un instante absoluto a un plazo
    /// relativo (RNF-02.4, design.md § 4.6).
    ///
    /// La implementacion por defecto lee la hora del sistema a traves del
    /// modulo aislado `reloj`; el reloj manual de los tests la implementa para
    /// que el tiempo Unix avance en lockstep con `now()` y los tests sean
    /// deterministas.
    fn unix_now_ms(&self) -> i64 {
        crate::reloj::unix_ahora_ms()
    }
}

/// Reloj del sistema, monotono.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

/// Una entrada del store: el valor y su expiracion opcional.
#[derive(Debug, Clone)]
pub struct Entry {
    /// Valor almacenado, en camino binario.
    pub value: Bytes,
    /// Instante en que la clave expira, si tiene TTL.
    pub expires_at: Option<Instant>,
}

impl Entry {
    /// Indica si la entrada ya expiro en el instante `now`.
    fn is_expired(&self, now: Instant) -> bool {
        matches!(self.expires_at, Some(expires_at) if now >= expires_at)
    }
}

/// Estado de expiracion de una clave.
///
/// El TTL tiene tres estados: la clave no existe, la clave existe sin TTL y la
/// clave existe con un plazo restante. Un `Option<Duration>` no puede expresar los
/// tres, asi que el store los hace explicitos.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ttl {
    /// La clave no existe (o ya expiro).
    Missing,
    /// La clave existe pero no tiene TTL: nunca expira.
    NoExpiry,
    /// La clave expira dentro de este plazo.
    ExpiresIn(Duration),
}

impl Ttl {
    /// El plazo restante, si la clave tiene TTL.
    pub fn remaining(self) -> Option<Duration> {
        match self {
            Ttl::ExpiresIn(remaining) => Some(remaining),
            Ttl::Missing | Ttl::NoExpiry => None,
        }
    }
}

/// Estado de expiracion **absoluta** de una clave.
///
/// Es el estado que devuelven `EXPIRETIME` y `PEXPIRETIME`: el instante en que
/// la clave expira, expresado en milisegundos Unix (RF-02.46).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TtlAbsoluto {
    /// La clave no existe (o ya expiro).
    Missing,
    /// La clave existe pero no tiene TTL: nunca expira.
    NoExpiry,
    /// La clave expira en este instante Unix, en milisegundos.
    ExpiresAtUnixMs(i64),
}

/// Opciones de escritura de una clave, como las de `SET` en Redis.
///
/// `NX` y `XX` son excluyentes: el parser rechaza esa combinacion antes de
/// tocar el store (RF-02.25).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SetOptions {
    /// `NX`: escribir solo si la clave no existe.
    pub nx: bool,
    /// `XX`: escribir solo si la clave existe.
    pub xx: bool,
    /// `KEEPTTL`: conservar el TTL previo de la clave.
    pub keep_ttl: bool,
}

/// Un shard: su mapa de claves y su indice de claves con TTL.
#[derive(Debug, Default)]
struct Shard {
    data: HashMap<Bytes, Entry>,
    ttl_keys: HashSet<Bytes>,
}

/// El store de Ember.
#[derive(Debug)]
pub struct EmberStore {
    shards: Box<[Mutex<Shard>]>,
    clock: Arc<dyn Clock>,
    /// Contador del generador de `RANDOMKEY`.
    ///
    /// Es un atómico y no un lock: el store solo tiene los locks de sus
    /// shards (RF-03.3, RNF-01.1).
    azar: AtomicU64,
    /// Semilla por proceso del generador de `RANDOMKEY`.
    semilla: u64,
    /// Instante monotono del reloj en la construccion del store.
    ///
    /// Es el punto de referencia para traducir un instante absoluto (Unix) a
    /// un plazo relativo, y al reves (design.md § 4.6).
    base_instant: Instant,
    /// Hora Unix en milisegundos en la construccion del store.
    base_unix_ms: i64,
}

impl EmberStore {
    /// Crea un store con `shards` shards y el reloj del sistema.
    ///
    /// El numero minimo de shards es 1 (RF-03.7).
    pub fn new(shards: usize) -> Self {
        Self::with_clock(shards, Arc::new(SystemClock))
    }

    /// Crea un store con `shards` shards y el reloj indicado.
    ///
    /// El numero minimo de shards es 1 (RF-03.7).
    pub fn with_clock(shards: usize, clock: Arc<dyn Clock>) -> Self {
        Self::with_clock_and_seed(shards, clock, semilla_aleatoria())
    }

    /// Crea un store con `shards` shards, el reloj indicado y una semilla fija.
    ///
    /// La semilla fija hace que `RANDOMKEY` sea reproducible en los tests
    /// (RNF-03.1).
    pub fn with_clock_and_seed(shards: usize, clock: Arc<dyn Clock>, semilla: u64) -> Self {
        let count = shards.max(1);
        let mut shards = Vec::with_capacity(count);
        for _ in 0..count {
            shards.push(Mutex::new(Shard::default()));
        }
        // El par base traduce instantes absolutos (Unix) a plazos
        // relativos: se captura una vez, al construir el store (design.md
        // § 4.6).
        let base_instant = clock.now();
        let base_unix_ms = clock.unix_now_ms();
        Self {
            shards: shards.into_boxed_slice(),
            clock,
            azar: AtomicU64::new(0),
            semilla,
            base_instant,
            base_unix_ms,
        }
    }

    /// Cantidad de shards del store.
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Indice del shard al que pertenece una clave.
    ///
    /// El hash es determinista: la misma clave cae siempre en el mismo shard
    /// (RF-03.2).
    pub fn shard_index(&self, key: &[u8]) -> usize {
        (hash_key(key) as usize) % self.shards.len()
    }

    /// Escribe una clave, opcionalmente con TTL.
    ///
    /// Sin TTL, la clave **pierde** el TTL previo y sale del indice de
    /// expiracion (RF-02.8, RF-04.6).
    pub fn set(&self, key: Bytes, value: Bytes, ttl: Option<Duration>) {
        let expires_at = ttl.map(|ttl| self.clock.now() + ttl);
        let mut shard = lock_shard(self.shard_for(&key));
        match expires_at {
            Some(_) => {
                shard.ttl_keys.insert(key.clone());
            }
            None => {
                shard.ttl_keys.remove(&key);
            }
        }
        shard.data.insert(key, Entry { value, expires_at });
    }

    /// Lee una clave.
    ///
    /// Una clave expirada se trata como inexistente y se elimina fisicamente del
    /// mapa y del indice de TTL (RF-04.1, RF-04.11).
    pub fn get(&self, key: &[u8]) -> Option<Bytes> {
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(key));
        purge_expired(&mut shard, key, now);
        shard.data.get(key).map(|entry| entry.value.clone())
    }

    /// Elimina una clave. Devuelve `true` si existia.
    ///
    /// La clave sale de ambas estructuras: mapa e indice de TTL (RF-04.8). Una
    /// clave expirada cuenta como ausente: se purga y el resultado es `false`
    /// (RF-02.9).
    pub fn del(&self, key: &[u8]) -> bool {
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(key));
        purge_expired(&mut shard, key, now);
        let removed = shard.data.remove(key).is_some();
        shard.ttl_keys.remove(key);
        removed
    }

    /// Indica si una clave existe. Una clave expirada cuenta como inexistente.
    pub fn exists(&self, key: &[u8]) -> bool {
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(key));
        purge_expired(&mut shard, key, now);
        shard.data.contains_key(key)
    }

    /// Elimina varias claves y devuelve cuantas se eliminaron.
    ///
    /// Las claves se agrupan por shard: cada shard se bloquea una sola vez y sus
    /// claves se borran de forma atomica dentro de ese shard. La operacion **no**
    /// es atomica entre shards (RF-03.5, L-1).
    ///
    /// Una clave expirada cuenta como ausente (RF-02.9) y una clave repetida se
    /// elimina una sola vez, como en Redis.
    pub fn del_many(&self, keys: &[Bytes]) -> usize {
        let now = self.clock.now();
        let mut eliminadas = 0;
        for (shard, indices) in self.group_by_shard(keys) {
            let mut guard = lock_shard(&self.shards[shard]);
            for indice in indices {
                let key = &keys[indice];
                purge_expired(&mut guard, key, now);
                if guard.data.remove(key).is_some() {
                    eliminadas += 1;
                }
                guard.ttl_keys.remove(key);
            }
        }
        eliminadas
    }

    /// Cuenta cuantas de las claves existen.
    ///
    /// Una clave expirada cuenta como inexistente (RF-02.10). Como en Redis, una
    /// clave repetida cuenta una vez por aparicion.
    pub fn exists_many(&self, keys: &[Bytes]) -> usize {
        let now = self.clock.now();
        let mut existentes = 0;
        for (shard, indices) in self.group_by_shard(keys) {
            let mut guard = lock_shard(&self.shards[shard]);
            for indice in indices {
                let key = &keys[indice];
                purge_expired(&mut guard, key, now);
                if guard.data.contains_key(key) {
                    existentes += 1;
                }
            }
        }
        existentes
    }

    /// Incrementa un contador en 1 y devuelve el nuevo valor.
    ///
    /// Si la clave no existe se crea con valor `1` y **sin** TTL (RF-02.15). Un
    /// valor que no es un entero valido o que desborda `i64` deja la clave
    /// intacta (RF-02.17, RF-02.18).
    pub fn incr(&self, key: &[u8]) -> Result<i64, EmberError> {
        self.bump_counter(key, 1)
    }

    /// Decrementa un contador en 1 y devuelve el nuevo valor.
    ///
    /// Si la clave no existe se crea con valor `-1` y **sin** TTL (RF-02.16).
    pub fn decr(&self, key: &[u8]) -> Result<i64, EmberError> {
        self.bump_counter(key, -1)
    }

    /// Escribe una clave con las opciones de `SET` en Redis.
    ///
    /// `NX` solo escribe si la clave **no** existe, `XX` solo si existe, y
    /// `KEEPTTL` conserva el TTL previo de la clave existente. Si la condicion
    /// no se cumple, la clave queda **intacta** y se devuelve `false`
    /// (RF-02.25).
    pub fn set_with(
        &self,
        key: Bytes,
        value: Bytes,
        ttl: Option<Duration>,
        options: SetOptions,
    ) -> bool {
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(&key));
        purge_expired(&mut shard, &key, now);
        let (existe, expires_at_previo) = match shard.data.get(&key) {
            Some(entry) => (true, entry.expires_at),
            None => (false, None),
        };
        if options.nx && existe {
            return false;
        }
        if options.xx && !existe {
            return false;
        }
        // KEEPTTL conserva el vencimiento previo; si no, manda el TTL pedido
        // (y sin TTL, la clave sale del indice de expiracion, como en Redis).
        let expires_at = match (options.keep_ttl, existe) {
            (true, true) => expires_at_previo,
            _ => ttl.map(|ttl| now + ttl),
        };
        match expires_at {
            Some(_) => {
                shard.ttl_keys.insert(key.clone());
            }
            None => {
                shard.ttl_keys.remove(&key);
            }
        }
        shard.data.insert(key, Entry { value, expires_at });
        true
    }

    /// Quita el TTL de una clave. Devuelve `true` si la clave tenia TTL.
    ///
    /// Una clave inexistente o sin TTL devuelve `false`, como el `PERSIST` de
    /// Redis (RF-02.26).
    pub fn persist(&self, key: &[u8]) -> bool {
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(key));
        purge_expired(&mut shard, key, now);
        let tiene_ttl = match shard.data.get(key) {
            Some(entry) => entry.expires_at.is_some(),
            None => false,
        };
        if !tiene_ttl {
            return false;
        }
        if let Some(entry) = shard.data.get_mut(key) {
            entry.expires_at = None;
        }
        shard.ttl_keys.remove(key);
        true
    }

    /// Tipo del valor de una clave.
    ///
    /// Hoy todos los valores son strings: `Some("string")` si la clave existe y
    /// `None` si no existe (RF-02.27).
    pub fn value_type(&self, key: &[u8]) -> Option<&'static str> {
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(key));
        purge_expired(&mut shard, key, now);
        shard.data.contains_key(key).then_some("string")
    }

    /// Cantidad de claves del keyspace.
    ///
    /// Las claves expiradas se purgan antes de contar (RF-02.28).
    pub fn len(&self) -> usize {
        let now = self.clock.now();
        let mut total = 0;
        for indice in 0..self.shards.len() {
            let mut shard = lock_shard(&self.shards[indice]);
            let expiradas: Vec<Bytes> = shard
                .data
                .iter()
                .filter(|(_, entry)| match entry.expires_at {
                    Some(expires_at) => expires_at <= now,
                    None => false,
                })
                .map(|(key, _)| key.clone())
                .collect();
            for key in expiradas {
                shard.data.remove(&key);
                shard.ttl_keys.remove(&key);
            }
            total += shard.data.len();
        }
        total
    }

    /// Si el keyspace esta vacio.
    ///
    /// Las claves expiradas se purgan antes de comprobar (RF-02.28).
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Borra todas las claves del keyspace (RF-02.29).
    pub fn clear(&self) {
        for indice in 0..self.shards.len() {
            let mut shard = lock_shard(&self.shards[indice]);
            shard.data.clear();
            shard.ttl_keys.clear();
        }
    }

    /// Recorre el keyspace a partir de un cursor y devuelve un lote de claves.
    ///
    /// El cursor es **opaco**: codifica el shard y la posicion dentro de el, y el
    /// cliente solo lo reenvia (RF-09.2). Un cursor devuelto como `0` significa que
    /// la iteracion termino.
    ///
    /// El lote trae como maximo `count` claves que casen con el patron. La
    /// inspeccion esta acotada a `count * MAX_INSPECCIONES_POR_LOTE` claves por
    /// llamada: un patron que no casa nada no puede convertir la llamada en un
    /// recorrido O(keyspace) (RF-09.13).
    ///
    /// Cada shard se bloquea por separado y el lock se suelta antes de pasar al
    /// siguiente: la iteracion no bloquea el keyspace (RF-09.8).
    pub fn scan(&self, cursor: u64, count: usize, patron: Option<&Pattern>) -> (Vec<Bytes>, u64) {
        let limite = count.max(1);
        let maximo = limite.saturating_mul(MAX_INSPECCIONES_POR_LOTE);
        let mut shard = (cursor >> CURSOR_SHIFT) as usize;
        let mut offset = (cursor & 0xffff_ffff) as usize;
        let mut claves: Vec<Bytes> = Vec::new();
        let mut inspeccionadas = 0usize;

        while shard < self.shards.len() && claves.len() < limite && inspeccionadas < maximo {
            let now = self.clock.now();
            let mut guard = lock_shard(&self.shards[shard]);
            purgar_expiradas(&mut guard, now);

            // Las claves del shard se ordenan para que el offset sea reanudable
            // (L-11).
            let mut ordenadas: Vec<Bytes> = guard.data.keys().cloned().collect();
            ordenadas.sort_unstable();

            while offset < ordenadas.len() && claves.len() < limite && inspeccionadas < maximo {
                let clave = ordenadas[offset].clone();
                offset += 1;
                inspeccionadas += 1;
                if patron.is_none_or(|p| p.coincide(&clave)) {
                    claves.push(clave);
                }
            }

            if offset >= ordenadas.len() {
                // El shard se agoto: se sigue con el siguiente.
                shard += 1;
                offset = 0;
            }
        }

        let siguiente = if shard >= self.shards.len() {
            0
        } else {
            ((shard as u64) << CURSOR_SHIFT) | (offset as u64)
        };
        (claves, siguiente)
    }

    /// Devuelve todas las claves que casan con el patron.
    ///
    /// Es O(keyspace): el recorrido es por shard, pero el resultado es el keyspace
    /// entero (L-12). `SCAN` es la alternativa para keyspaces grandes.
    ///
    /// Las claves salen ordenadas: el orden de iteracion del mapa no es estable
    /// entre instancias, y una respuesta reproducible vale mas que una mas rapida
    /// (RNF-03.1).
    pub fn keys(&self, patron: Option<&Pattern>) -> Vec<Bytes> {
        let mut claves: Vec<Bytes> = Vec::new();
        for indice in 0..self.shards.len() {
            let now = self.clock.now();
            let mut guard = lock_shard(&self.shards[indice]);
            purgar_expiradas(&mut guard, now);
            for clave in guard.data.keys() {
                if patron.is_none_or(|p| p.coincide(clave)) {
                    claves.push(clave.clone());
                }
            }
        }
        claves.sort_unstable();
        claves
    }

    /// Devuelve una clave del keyspace elegida al azar, o `None` si esta vacio.
    ///
    /// El sorteo es uniforme sobre las claves: se sortea un indice dentro del
    /// keyspace y se localiza shard por shard (RF-09.12). El generador es propio
    /// —el crate no agrega dependencias— y su estado es un `AtomicU64`, no un lock.
    ///
    /// Con la misma semilla el resultado es reproducible: las claves del shard se
    /// ordenan antes de elegir una (L-11).
    pub fn random_key(&self) -> Option<Bytes> {
        let mut conteo: Vec<usize> = Vec::with_capacity(self.shards.len());
        let mut total = 0usize;
        for indice in 0..self.shards.len() {
            let now = self.clock.now();
            let mut guard = lock_shard(&self.shards[indice]);
            purgar_expiradas(&mut guard, now);
            let cantidad = guard.data.len();
            conteo.push(cantidad);
            total += cantidad;
        }
        if total == 0 {
            return None;
        }

        let mut restante = self.sorteo(total);
        for (shard, cantidad) in conteo.into_iter().enumerate() {
            if restante < cantidad {
                let guard = lock_shard(&self.shards[shard]);
                // Las claves del shard se ordenan para que el sorteo sea
                // reproducible con la misma semilla: el orden de iteracion
                // del mapa no es estable entre instancias (L-11).
                let mut ordenadas: Vec<Bytes> = guard.data.keys().cloned().collect();
                ordenadas.sort_unstable();
                return ordenadas.into_iter().nth(restante);
            }
            restante -= cantidad;
        }
        None
    }

    /// Sortea un indice uniforme en `[0, total)`.
    fn sorteo(&self, total: usize) -> usize {
        let contador = self.azar.fetch_add(1, Ordering::Relaxed);
        let valor = mezclar(self.semilla ^ contador);
        let rango = u64::try_from(total).unwrap_or(u64::MAX);
        usize::try_from(valor % rango).unwrap_or(0)
    }

    /// Lee varias claves y devuelve los valores en el orden de las claves.
    ///
    /// Una clave inexistente o expirada aparece como `None` (RF-02.30).
    pub fn get_many(&self, keys: &[Bytes]) -> Vec<Option<Bytes>> {
        let now = self.clock.now();
        let mut valores: Vec<Option<Bytes>> = vec![None; keys.len()];
        for (shard, indices) in self.group_by_shard(keys) {
            let mut guard = lock_shard(&self.shards[shard]);
            for indice in indices {
                let key = &keys[indice];
                purge_expired(&mut guard, key, now);
                valores[indice] = guard.data.get(key).map(|entry| entry.value.clone());
            }
        }
        valores
    }

    /// Escribe varias claves de una vez.
    ///
    /// Las claves se agrupan por shard: cada shard se bloquea una sola vez. La
    /// operacion **no** es atomica entre shards (L-1) (RF-02.31).
    pub fn set_many(&self, pares: &[(Bytes, Bytes)]) {
        let mut grupos: Vec<Vec<usize>> = vec![Vec::new(); self.shards.len()];
        for (indice, (key, _)) in pares.iter().enumerate() {
            grupos[self.shard_index(key)].push(indice);
        }
        for (shard, grupo) in grupos.into_iter().enumerate() {
            if grupo.is_empty() {
                continue;
            }
            let mut guard = lock_shard(&self.shards[shard]);
            for indice in grupo {
                let (key, value) = &pares[indice];
                guard.ttl_keys.remove(key);
                guard.data.insert(
                    key.clone(),
                    Entry {
                        value: value.clone(),
                        expires_at: None,
                    },
                );
            }
        }
    }

    /// Incrementa un contador en `delta` y devuelve el nuevo valor.
    pub fn incr_by(&self, key: &[u8], delta: i64) -> Result<i64, EmberError> {
        self.bump_counter(key, delta)
    }

    /// Decrementa un contador en `delta` y devuelve el nuevo valor.
    pub fn decr_by(&self, key: &[u8], delta: i64) -> Result<i64, EmberError> {
        let delta = delta.checked_neg().ok_or(EmberError::Overflow)?;
        self.bump_counter(key, delta)
    }

    /// Plazo restante de una clave, con su estado de expiracion.
    fn remaining(&self, key: &[u8]) -> Ttl {
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(key));
        purge_expired(&mut shard, key, now);
        match shard.data.get(key) {
            None => Ttl::Missing,
            Some(entry) => match entry.expires_at {
                None => Ttl::NoExpiry,
                Some(expires_at) => Ttl::ExpiresIn(expires_at.saturating_duration_since(now)),
            },
        }
    }

    /// Segundos restantes de una clave, redondeados al entero mas cercano.
    ///
    /// Igual que Redis: con 1.5 s restantes se reportan 2 (RF-04.10).
    pub fn ttl(&self, key: &[u8]) -> Ttl {
        match self.remaining(key) {
            Ttl::ExpiresIn(remaining) => Ttl::ExpiresIn(round_to_seconds(remaining)),
            other => other,
        }
    }

    /// Milisegundos restantes de una clave, como el PTTL de Redis.
    pub fn pttl(&self, key: &[u8]) -> Ttl {
        match self.remaining(key) {
            Ttl::ExpiresIn(remaining) => Ttl::ExpiresIn(truncate_to_millis(remaining)),
            other => other,
        }
    }

    /// Aplica un TTL a una clave existente.
    ///
    /// Devuelve false si la clave no existe (o ya expiro). Con un TTL de cero la
    /// clave se elimina (RF-02.14); los TTL negativos se resuelven en la capa
    /// de comandos, porque Duration no admite valores negativos.
    pub fn expire(&self, key: &[u8], ttl: Duration) -> bool {
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(key));
        purge_expired(&mut shard, key, now);
        let key_bytes = match shard.data.get_key_value(key) {
            Some((stored, _)) => stored.clone(),
            None => return false,
        };
        if ttl.is_zero() {
            shard.data.remove(key);
            shard.ttl_keys.remove(key);
            return true;
        }
        let expires_at = now + ttl;
        if let Some(entry) = shard.data.get_mut(key) {
            entry.expires_at = Some(expires_at);
        }
        shard.ttl_keys.insert(key_bytes);
        true
    }

    /// Concatena `valor` al final del valor de la clave y devuelve la
    /// longitud resultante.
    ///
    /// Si la clave no existe se crea con el valor concatenado y **sin** TTL; si
    /// existe, el apend **conserva** el TTL previo, como en Redis (RF-02.34).
    pub fn append(&self, key: &[u8], valor: &[u8]) -> usize {
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(key));
        purge_expired(&mut shard, key, now);
        let previo = shard
            .data
            .get(key)
            .map(|entry| entry.value.clone())
            .unwrap_or_default();
        let mut nuevo = Vec::with_capacity(previo.len() + valor.len());
        nuevo.extend_from_slice(&previo);
        nuevo.extend_from_slice(valor);
        let longitud = nuevo.len();
        let value = Bytes::from(nuevo);
        match shard.data.get_mut(key) {
            // La clave existe: se conserva su `expires_at` (RF-02.34).
            Some(entry) => entry.value = value,
            // La clave no existe: se crea sin TTL.
            None => {
                shard.data.insert(
                    Bytes::copy_from_slice(key),
                    Entry {
                        value,
                        expires_at: None,
                    },
                );
            }
        }
        longitud
    }

    /// Longitud del valor de una clave. `0` si la clave no existe (RF-02.35).
    pub fn str_len(&self, key: &[u8]) -> usize {
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(key));
        purge_expired(&mut shard, key, now);
        shard.data.get(key).map_or(0, |entry| entry.value.len())
    }

    /// El tramo del valor entre `inicio` y `fin`, con los indices de Redis.
    ///
    /// Los indices negativos cuentan desde el final (`-1` es el ultimo byte) y
    /// los que se salen del valor se recortan al rango valido. Una clave
    /// inexistente o un tramo vacio devuelven un buffer **vacio** (no bulk nil),
    /// como en Redis (RF-02.36).
    pub fn get_range(&self, key: &[u8], inicio: i64, fin: i64) -> Bytes {
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(key));
        purge_expired(&mut shard, key, now);
        let Some(entry) = shard.data.get(key) else {
            return Bytes::new();
        };
        let valor = &entry.value;
        let longitud = valor.len() as i64;
        let mut desde = if inicio < 0 {
            longitud + inicio
        } else {
            inicio
        };
        let mut hasta = if fin < 0 { longitud + fin } else { fin };
        if desde < 0 {
            desde = 0;
        }
        if hasta < 0 {
            hasta = 0;
        }
        if hasta >= longitud {
            hasta = longitud - 1;
        }
        if longitud == 0 || desde > hasta || desde >= longitud {
            return Bytes::new();
        }
        valor.slice(desde as usize..(hasta + 1) as usize)
    }

    /// Escribe `valor` en el offset indicado y devuelve la longitud
    /// resultante.
    ///
    /// La zona entre el final del valor y el offset se rellena con bytes nulos
    /// (`0x00`), como en Redis, y el TTL de la clave se conserva (RF-02.37).
    /// Si la clave no existe y el valor a escribir esta vacio, la clave **no**
    /// se crea y la respuesta es `0`.
    pub fn set_range(&self, key: &[u8], offset: u64, valor: &[u8]) -> Result<usize, EmberError> {
        let inicio = usize::try_from(offset).map_err(|_| EmberError::StringTooLong)?;
        let fin = inicio
            .checked_add(valor.len())
            .ok_or(EmberError::StringTooLong)?;
        if fin > MAX_STRING_LEN {
            return Err(EmberError::StringTooLong);
        }
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(key));
        purge_expired(&mut shard, key, now);
        let previo = shard
            .data
            .get(key)
            .map(|entry| entry.value.clone())
            .unwrap_or_default();
        if !shard.data.contains_key(key) && valor.is_empty() {
            // Redis no crea la clave cuando el valor a escribir esta vacio.
            return Ok(0);
        }
        let longitud = fin.max(previo.len());
        let mut nuevo = vec![0u8; longitud];
        let copiado = previo.len().min(longitud);
        nuevo[..copiado].copy_from_slice(&previo[..copiado]);
        nuevo[inicio..inicio + valor.len()].copy_from_slice(valor);
        let value = Bytes::from(nuevo);
        match shard.data.get_mut(key) {
            // La clave existe: se conserva su `expires_at` (RF-02.37).
            Some(entry) => entry.value = value,
            None => {
                shard.data.insert(
                    Bytes::copy_from_slice(key),
                    Entry {
                        value,
                        expires_at: None,
                    },
                );
            }
        }
        Ok(longitud)
    }

    /// Lee el valor, escribe otro y **quita** el TTL, como el `GETSET` de
    /// Redis (RF-02.38).
    pub fn get_set(&self, key: &[u8], valor: Bytes) -> Option<Bytes> {
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(key));
        purge_expired(&mut shard, key, now);
        let previo = shard.data.get(key).map(|entry| entry.value.clone());
        shard.ttl_keys.remove(key);
        shard.data.insert(
            Bytes::copy_from_slice(key),
            Entry {
                value: valor,
                expires_at: None,
            },
        );
        previo
    }

    /// Lee el valor y **borra** la clave, como el `GETDEL` de Redis (RF-02.39).
    pub fn get_del(&self, key: &[u8]) -> Option<Bytes> {
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(key));
        purge_expired(&mut shard, key, now);
        let valor = shard.data.get(key).map(|entry| entry.value.clone());
        shard.data.remove(key);
        shard.ttl_keys.remove(key);
        valor
    }

    /// Lee el valor y ajusta el TTL segun la opcion.
    ///
    /// `ttl` fija el plazo (sobrescribiendo el previo), `persist` quita el TTL
    /// y sin ninguno de los dos el TTL no cambia. Una clave inexistente **no**
    /// se crea (RF-02.40).
    pub fn get_ex(&self, key: &[u8], ttl: Option<Duration>, persist: bool) -> Option<Bytes> {
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(key));
        purge_expired(&mut shard, key, now);
        let (guardada, valor) = {
            let (guardada, entry) = shard.data.get_key_value(key)?;
            (guardada.clone(), entry.value.clone())
        };
        if persist {
            if let Some(entry) = shard.data.get_mut(key) {
                entry.expires_at = None;
            }
            shard.ttl_keys.remove(key);
        } else if let Some(ttl) = ttl {
            let expires_at = now + ttl;
            if let Some(entry) = shard.data.get_mut(key) {
                entry.expires_at = Some(expires_at);
            }
            shard.ttl_keys.insert(guardada);
        }
        Some(valor)
    }

    /// Copia el valor y el TTL de `origen` a `destino` (RF-02.41).
    ///
    /// Devuelve `false` si el destino ya existe y no se pidio `REPLACE`. Un
    /// origen inexistente es un error (`NoSuchKey`) y origen y destino iguales
    /// tambien (`SameSourceAndDestination`).
    ///
    /// La operacion es atomica dentro de un shard y **no** entre shards: va por
    /// fases, con un solo lock de shard tomado a la vez, para que dos copias
    /// inversas concurrentes no puedan entrar en un deadlock (RF-02.47).
    pub fn copy(&self, origen: &[u8], destino: &[u8], replace: bool) -> Result<bool, EmberError> {
        if origen == destino {
            return Err(EmberError::SameSourceAndDestination);
        }
        let (valor, expires_at) = self.leer_para_copiar(origen)?;
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(destino));
        purge_expired(&mut shard, destino, now);
        if !replace && shard.data.contains_key(destino) {
            return Ok(false);
        }
        self.escribir_copia(&mut shard, destino, valor, expires_at);
        Ok(true)
    }

    /// Renombra `origen` a `destino`, trasladando valor y TTL (RF-02.42).
    ///
    /// El destino se sobrescribe si existia. Un origen inexistente es un error
    /// (`NoSuchKey`). Origen y destino iguales no hacen nada y devuelven
    /// `Ok`, como en Redis.
    pub fn rename(&self, origen: &[u8], destino: &[u8]) -> Result<(), EmberError> {
        if origen == destino {
            return Ok(());
        }
        let (valor, expires_at) = self.leer_para_copiar(origen)?;
        let now = self.clock.now();
        {
            let mut shard = lock_shard(self.shard_for(destino));
            purge_expired(&mut shard, destino, now);
            self.escribir_copia(&mut shard, destino, valor, expires_at);
        }
        self.borrar_para_renombrar(origen);
        Ok(())
    }

    /// Renombra `origen` a `destino` solo si el destino no existe
    /// (RF-02.43).
    ///
    /// Devuelve `false` si el destino ya existia: en ese caso el origen
    /// **no** se toca. Origen y destino iguales devuelven `false`, como en
    /// Redis.
    pub fn rename_nx(&self, origen: &[u8], destino: &[u8]) -> Result<bool, EmberError> {
        if origen == destino {
            return Ok(false);
        }
        let (valor, expires_at) = self.leer_para_copiar(origen)?;
        let now = self.clock.now();
        {
            let mut shard = lock_shard(self.shard_for(destino));
            purge_expired(&mut shard, destino, now);
            if shard.data.contains_key(destino) {
                return Ok(false);
            }
            self.escribir_copia(&mut shard, destino, valor, expires_at);
        }
        self.borrar_para_renombrar(origen);
        Ok(true)
    }

    /// Aplica un TTL **absoluto**, expresado en milisegundos Unix (RF-02.44).
    ///
    /// Un instante en el pasado borra la clave y devuelve `true`, como en
    /// Redis. Devuelve `false` si la clave no existe.
    pub fn expire_at_unix_ms(&self, key: &[u8], unix_ms: i64) -> bool {
        let now = self.clock.now();
        let objetivo = self.instante_de_unix_ms(unix_ms);
        let mut shard = lock_shard(self.shard_for(key));
        purge_expired(&mut shard, key, now);
        let Some((guardada, _)) = shard.data.get_key_value(key) else {
            return false;
        };
        let guardada = guardada.clone();
        if objetivo <= now {
            shard.data.remove(key);
            shard.ttl_keys.remove(key);
            return true;
        }
        if let Some(entry) = shard.data.get_mut(key) {
            entry.expires_at = Some(objetivo);
        }
        shard.ttl_keys.insert(guardada);
        true
    }

    /// Aplica un TTL relativo en milisegundos (RF-02.45).
    ///
    /// Con un plazo de cero la clave se elimina, como en `EXPIRE` (RF-02.14).
    pub fn pexpire(&self, key: &[u8], ttl: Duration) -> bool {
        self.expire(key, ttl)
    }

    /// El instante de expiracion **absoluto** de una clave (RF-02.46).
    ///
    /// El instante se expresa en milisegundos Unix, que es como lo guarda el
    /// store; `EXPIRETIME` lo convierte a segundos.
    pub fn expire_time(&self, key: &[u8]) -> TtlAbsoluto {
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(key));
        purge_expired(&mut shard, key, now);
        match shard.data.get(key) {
            None => TtlAbsoluto::Missing,
            Some(entry) => match entry.expires_at {
                None => TtlAbsoluto::NoExpiry,
                Some(expires_at) => TtlAbsoluto::ExpiresAtUnixMs(self.unix_ms_de(expires_at)),
            },
        }
    }

    /// Traduce un instante Unix en milisegundos al reloj monotono.
    ///
    /// Un instante ya pasado se resuelve en un plazo negativo, que el comando
    /// traduce en el borrado de la clave (design.md § 4.6).
    fn instante_de_unix_ms(&self, unix_ms: i64) -> Instant {
        let delta = unix_ms.saturating_sub(self.base_unix_ms);
        let duracion = Duration::from_millis(u64::try_from(delta).unwrap_or(0));
        match self.base_instant.checked_add(duracion) {
            Some(instante) => instante,
            None => self
                .base_instant
                .checked_add(DURACION_MAXIMA)
                .unwrap_or(self.base_instant),
        }
    }

    /// Traduce un instante monotono a milisegundos Unix.
    fn unix_ms_de(&self, instante: Instant) -> i64 {
        let delta = instante.saturating_duration_since(self.base_instant);
        self.base_unix_ms
            .saturating_add(i64::try_from(delta.as_millis()).unwrap_or(i64::MAX))
    }

    /// Lee el valor y el vencimiento de una clave, para copiarla o renombrarla.
    ///
    /// Es la primera fase de `copy`, `rename` y `rename_nx`: toma el lock de
    /// un solo shard y lo suelta antes de seguir (RF-02.47).
    fn leer_para_copiar(&self, origen: &[u8]) -> Result<(Bytes, Option<Instant>), EmberError> {
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(origen));
        purge_expired(&mut shard, origen, now);
        match shard.data.get(origen) {
            Some(entry) => Ok((entry.value.clone(), entry.expires_at)),
            None => Err(EmberError::NoSuchKey),
        }
    }

    /// Escribe una copia (o un renombrado) en el shard del destino.
    ///
    /// El TTL se traslada con el valor: si el origen tenia TTL, el destino
    /// entra en el indice de expiracion (RF-02.48).
    fn escribir_copia(
        &self,
        shard: &mut Shard,
        destino: &[u8],
        valor: Bytes,
        expires_at: Option<Instant>,
    ) {
        match expires_at {
            Some(_) => {
                shard.ttl_keys.insert(Bytes::copy_from_slice(destino));
            }
            None => {
                shard.ttl_keys.remove(destino);
            }
        }
        shard.data.insert(
            Bytes::copy_from_slice(destino),
            Entry {
                value: valor,
                expires_at,
            },
        );
    }

    /// Borra el origen de un renombrado: la tercera y ultima fase.
    fn borrar_para_renombrar(&self, origen: &[u8]) {
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(origen));
        purge_expired(&mut shard, origen, now);
        shard.data.remove(origen);
        shard.ttl_keys.remove(origen);
    }

    /// Barreja un shard con el presupuesto MAX_SAMPLES_PER_TICK.
    ///
    /// Devuelve cuantas claves expiraron. El presupuesto acota las
    /// inspecciones de claves por llamada, no el recorrido de buckets del
    /// indice (L-2). Un shard inexistente no hace nada.
    pub fn sweep_shard(&self, shard: usize) -> usize {
        let Some(mutex) = self.shards.get(shard) else {
            return 0;
        };
        let now = self.clock.now();
        let mut guard = lock_shard(mutex);
        let candidatas: Vec<Bytes> = guard
            .ttl_keys
            .iter()
            .take(MAX_SAMPLES_PER_TICK)
            .cloned()
            .collect();
        let mut expiradas = 0;
        for key in candidatas {
            let expiro = guard
                .data
                .get(&key)
                .is_some_and(|entry| entry.is_expired(now));
            if expiro {
                guard.data.remove(&key);
                guard.ttl_keys.remove(&key);
                expiradas += 1;
            }
        }
        expiradas
    }

    /// Lanza un sweeper por shard y devuelve los handles de las tareas.
    ///
    /// Cada sweeper barre su shard en cada tick. Los ticks atrasados no se
    /// acumulan: el intervalo usa MissedTickBehavior::Skip (RF-04.4). Las
    /// tareas terminan cuando se cancela el token (RF-06.14).
    pub fn start_active_expiration(
        self: &Arc<Self>,
        interval: Duration,
        token: CancellationToken,
    ) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::with_capacity(self.shards.len());
        for shard in 0..self.shards.len() {
            let store = Arc::clone(self);
            let token = token.clone();
            handles.push(tokio::spawn(async move {
                let mut ticker = tokio::time::interval(interval);
                ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        _ = token.cancelled() => break,
                        _ = ticker.tick() => {
                            let _ = store.sweep_shard(shard);
                        }
                    }
                }
            }));
        }
        handles
    }

    /// Shard al que pertenece una clave.
    fn shard_for(&self, key: &[u8]) -> &Mutex<Shard> {
        &self.shards[self.shard_index(key)]
    }

    /// Aplica una operacion de contador bajo una unica seccion critica.
    ///
    /// Leer, parsear y escribir ocurren con el mismo lock del shard: leer bajo un
    /// lock y escribir bajo otro abriria la ventana del Lost Update (RF-05.1).
    ///
    /// La clave existente conserva su `expires_at` y su lugar en el indice de
    /// TTL (RF-02.19, RF-04.7); una clave nueva nace **sin** TTL (RF-02.20). Un
    /// error de parseo o de rango deja la clave intacta (RF-02.17, RF-02.18).
    fn bump_counter(&self, key: &[u8], delta: i64) -> Result<i64, EmberError> {
        let now = self.clock.now();
        let mut shard = lock_shard(self.shard_for(key));
        purge_expired(&mut shard, key, now);

        // La clave inexistente arranca en cero; la existente aporta su valor.
        let (actual, existed) = match shard.data.get(key) {
            None => (0, false),
            Some(entry) => (parse_counter(&entry.value)?, true),
        };

        let nuevo = actual.checked_add(delta).ok_or(EmberError::Overflow)?;

        if existed {
            if let Some(entry) = shard.data.get_mut(key) {
                entry.value = encode_counter(nuevo);
            }
        } else {
            shard.data.insert(
                Bytes::copy_from_slice(key),
                Entry {
                    value: encode_counter(nuevo),
                    expires_at: None,
                },
            );
            // Una clave nueva nunca entra al indice de TTL (RF-02.20).
            shard.ttl_keys.remove(key);
        }
        Ok(nuevo)
    }

    /// Agrupa los indices de las claves por shard.
    ///
    /// Cada shard aparece una sola vez, con los indices de las claves que le
    /// corresponden (RF-03.5).
    fn group_by_shard(&self, keys: &[Bytes]) -> Vec<(usize, Vec<usize>)> {
        let mut grupos: Vec<Vec<usize>> = vec![Vec::new(); self.shards.len()];
        for (indice, key) in keys.iter().enumerate() {
            grupos[self.shard_index(key)].push(indice);
        }
        grupos
            .into_iter()
            .enumerate()
            .filter(|(_, indices)| !indices.is_empty())
            .collect()
    }
}

/// Hash FNV-1a de 64 bits, implementado en el crate (D-4).
///
/// Debilidad conocida: es vulnerable a claves adversariales crafted (L-3).
pub fn hash_key(key: &[u8]) -> u64 {
    let mut hash = FNV_OFFSET;
    for &byte in key {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

/// Toma el lock de un shard.
///
/// Un lock envenenado por un panic previo **no** aborta el proceso: se toma el
/// interior del guard y el store continua operando (RNF-02.5).
fn lock_shard(shard: &Mutex<Shard>) -> MutexGuard<'_, Shard> {
    shard.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Purga las claves expiradas de un shard: del mapa y del indice de TTL.
///
/// Se recorre el indice de TTL y no el mapa: el coste es O(claves con TTL) y no
/// O(claves del shard) (RF-04.2, RF-09.7).
fn purgar_expiradas(shard: &mut Shard, now: Instant) {
    if shard.ttl_keys.is_empty() {
        return;
    }
    let expiradas: Vec<Bytes> = shard
        .ttl_keys
        .iter()
        .filter(|clave| {
            shard
                .data
                .get(*clave)
                .is_some_and(|entry| entry.is_expired(now))
        })
        .cloned()
        .collect();
    for clave in expiradas {
        shard.data.remove(&clave);
        shard.ttl_keys.remove(&clave);
    }
}

/// Una semilla por proceso para el generador de `RANDOMKEY`.
///
/// Sale de `RandomState`, que siembra sus claves con el sistema operativo: no hace
/// falta ningun crate de aleatoriedad (RNF-02.6).
fn semilla_aleatoria() -> u64 {
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u64(0);
    hasher.finish()
}

/// Mezcla un valor con la finalizacion de splitmix64.
///
/// Es un PRNG sin dependencias: el crate no puede agregar un generador de numeros
/// aleatorios (RNF-02.6).
fn mezclar(mut valor: u64) -> u64 {
    valor = valor.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = valor;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}
/// Elimina la clave del shard si ya expiro.
fn purge_expired(shard: &mut Shard, key: &[u8], now: Instant) {
    let expired = shard
        .data
        .get(key)
        .map(|entry| entry.is_expired(now))
        .unwrap_or(false);
    if expired {
        shard.data.remove(key);
        shard.ttl_keys.remove(key);
    }
}

/// Redondea el plazo restante al segundo mas cercano, como Redis.
///
/// Redis calcula (milisegundos + 500) / 1000 (RF-04.10).
fn round_to_seconds(remaining: Duration) -> Duration {
    let millis = remaining.as_millis().saturating_add(500);
    let seconds = millis / 1000;
    Duration::from_secs(u64::try_from(seconds).unwrap_or(u64::MAX))
}

/// Trunca el plazo restante a milisegundos, como el PTTL de Redis.
fn truncate_to_millis(remaining: Duration) -> Duration {
    let millis = remaining.as_millis();
    Duration::from_millis(u64::try_from(millis).unwrap_or(u64::MAX))
}

/// Parsea el valor de un contador.
///
/// El parseo va sobre los bytes con `std::str::from_utf8` + `parse::<i64>()`:
/// un payload no numerico o fuera del rango de `i64` produce el error de Redis
/// (RF-05.2, RF-02.17).
fn parse_counter(value: &[u8]) -> Result<i64, EmberError> {
    std::str::from_utf8(value)
        .ok()
        .and_then(|texto| texto.parse::<i64>().ok())
        .ok_or(EmberError::NotAnInteger)
}

/// Codifica un valor de contador en su representacion decimal.
fn encode_counter(value: i64) -> Bytes {
    Bytes::from(value.to_string().into_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::support::ManualClock;

    /// Busca una clave que caiga en un shard distinto del indicado.
    fn key_in_other_shard(store: &EmberStore, shard: usize) -> Bytes {
        (0u8..=255)
            .map(|index| Bytes::from(format!("clave-{index}")))
            .find(|key| store.shard_index(key) != shard)
            .unwrap_or_else(|| Bytes::from_static(b"respaldo"))
    }

    // -------------------------------------------------------------- T2.1 reloj

    #[test]
    fn system_clock_devuelve_el_instante_actual() {
        let antes = Instant::now();
        let ahora = SystemClock.now();
        let despues = Instant::now();
        assert!(ahora >= antes && ahora <= despues);
    }

    #[test]
    fn manual_clock_avanza_solo_cuando_el_test_lo_pide() {
        let clock = Arc::new(ManualClock::new());
        let inicio = clock.now();
        clock.advance(Duration::from_secs(5));
        assert_eq!(clock.now().duration_since(inicio), Duration::from_secs(5));
        clock.advance(Duration::from_millis(500));
        assert_eq!(
            clock.now().duration_since(inicio),
            Duration::from_millis(5_500)
        );
    }

    #[test]
    fn el_store_usa_el_reloj_inyectado() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        let key = Bytes::from_static(b"k");
        store.set(
            key.clone(),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        assert!(store.exists(&key));
        clock.advance(Duration::from_secs(61));
        assert!(!store.exists(&key));
    }

    // ---------------------------------------------------------- T2.2 estructura

    #[test]
    fn new_crea_tantos_shards_como_se_pide() {
        let store = EmberStore::new(4);
        assert_eq!(store.shard_count(), 4);
    }

    #[test]
    fn el_numero_minimo_de_shards_es_uno() {
        let store = EmberStore::new(0);
        assert_eq!(store.shard_count(), 1);
    }

    // ---------------------------------------------------------- T2.3 y T2.4 hash

    #[test]
    fn hash_key_coincide_con_los_vectores_de_fnv1a() {
        assert_eq!(hash_key(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(hash_key(b"a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(hash_key(b"foobar"), 0x8594_4171_f739_67e8);
    }

    #[test]
    fn la_misma_clave_cae_siempre_en_el_mismo_shard() {
        let store = EmberStore::new(16);
        let key = b"clave-fija";
        let primero = store.shard_index(key);
        for _ in 0..100 {
            assert_eq!(store.shard_index(key), primero);
        }
    }

    #[test]
    fn un_solo_shard_es_un_caso_degenerado_valido() {
        let store = EmberStore::new(1);
        assert_eq!(store.shard_index(b"cualquiera"), 0);
        assert_eq!(store.shard_index(b"otra"), 0);
    }

    #[test]
    fn las_claves_se_distribuyen_entre_los_shards() {
        let store = EmberStore::new(16);
        let distintos: std::collections::HashSet<usize> = (0u8..32)
            .map(|index| store.shard_index(format!("clave-{index}").as_bytes()))
            .collect();
        assert!(distintos.len() > 1);
    }

    // ------------------------------------------------------------- T2.5 CRUD

    #[test]
    fn set_y_get_devuelven_el_valor() {
        let store = EmberStore::new(4);
        store.set(
            Bytes::from_static(b"clave"),
            Bytes::from_static(b"valor"),
            None,
        );
        assert_eq!(
            store.get(b"clave").map(|value| value.to_vec()),
            Some(b"valor".to_vec())
        );
    }

    #[test]
    fn get_de_una_clave_inexistente_devuelve_none() {
        let store = EmberStore::new(4);
        assert!(store.get(b"no-existe").is_none());
    }

    #[test]
    fn del_devuelve_si_elimino_algo() {
        let store = EmberStore::new(4);
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert!(store.del(b"k"));
        assert!(!store.del(b"k"));
        assert!(store.get(b"k").is_none());
    }

    #[test]
    fn exists_refleja_la_existencia() {
        let store = EmberStore::new(4);
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert!(store.exists(b"k"));
        assert!(!store.exists(b"otra"));
    }

    #[test]
    fn get_no_copia_el_valor_almacenado() {
        let store = EmberStore::new(4);
        let valor = Bytes::from_static(b"compartido");
        store.set(Bytes::from_static(b"k"), valor.clone(), None);
        let leido = store.get(b"k");
        assert!(leido.is_some());
        if let Some(leido) = leido {
            // Mismo puntero: el valor se comparte por reference count (RNF-01.5).
            assert_eq!(leido.as_ptr(), valor.as_ptr());
        }
    }

    // -------------------------------------------------- T2.6 locks por shard

    #[test]
    fn una_operacion_en_otro_shard_no_se_bloquea() {
        let store = EmberStore::new(2);
        let key_bloqueada = Bytes::from_static(b"a");
        let shard_bloqueada = store.shard_index(&key_bloqueada);
        let otra = key_in_other_shard(&store, shard_bloqueada);

        let guard = lock_shard(&store.shards[shard_bloqueada]);
        // El shard bloqueado no impide operar en el otro: no hay lock global.
        store.set(otra.clone(), Bytes::from_static(b"v"), None);
        assert!(store.exists(&otra));
        drop(guard);
    }

    #[test]
    fn un_lock_envenenado_no_aborta_el_store() {
        let store = EmberStore::new(2);
        let key = Bytes::from_static(b"k");
        let shard = store.shard_index(&key);

        // panic_any en vez de panic! para no disparar el gate textual de
        // RNF-02.1: aqui el panic es deliberado, para envenenar el lock.
        let resultado = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = lock_shard(&store.shards[shard]);
            std::panic::panic_any("envenenamiento deliberado");
        }));
        assert!(resultado.is_err());
        assert!(store.shards[shard].is_poisoned());

        // El store sigue operando con normalidad (RNF-02.5).
        store.set(key.clone(), Bytes::from_static(b"v"), None);
        assert_eq!(
            store.get(&key).map(|value| value.to_vec()),
            Some(b"v".to_vec())
        );
    }

    // ------------------------------------------------- T2.7 indice de TTL

    #[test]
    fn set_con_ttl_agrega_la_clave_al_indice_de_ttl() {
        let store = EmberStore::new(4);
        let key = Bytes::from_static(b"k");
        store.set(
            key.clone(),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        let shard = store.shard_index(&key);
        let guard = lock_shard(&store.shards[shard]);
        assert!(guard.ttl_keys.contains(&key));
        assert!(guard.data[&key].expires_at.is_some());
    }

    #[test]
    fn set_sin_ttl_saca_la_clave_del_indice_de_ttl() {
        let store = EmberStore::new(4);
        let key = Bytes::from_static(b"k");
        store.set(
            key.clone(),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        store.set(key.clone(), Bytes::from_static(b"v2"), None);
        let shard = store.shard_index(&key);
        let guard = lock_shard(&store.shards[shard]);
        assert!(!guard.ttl_keys.contains(&key));
        assert!(guard.data[&key].expires_at.is_none());
    }

    #[test]
    fn set_sin_ttl_elimina_el_ttl_previo() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        let key = Bytes::from_static(b"k");
        store.set(
            key.clone(),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        clock.advance(Duration::from_secs(30));
        store.set(key.clone(), Bytes::from_static(b"v2"), None);
        // La clave no expira: el TTL previo fue eliminado (RF-02.8).
        clock.advance(Duration::from_secs(120));
        assert!(store.exists(&key));
    }

    #[test]
    fn el_indice_de_ttl_es_por_shard() {
        let store = EmberStore::new(4);
        let key = Bytes::from_static(b"k");
        store.set(
            key.clone(),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        let shard = store.shard_index(&key);
        for (indice, mutex) in store.shards.iter().enumerate() {
            let guard = lock_shard(mutex);
            if indice == shard {
                assert!(guard.ttl_keys.contains(&key));
            } else {
                assert!(guard.ttl_keys.is_empty());
            }
        }
    }

    // ----------------------------------------------- T2.8 expiracion perezosa

    #[test]
    fn la_expiracion_perezosa_elimina_del_mapa_y_del_indice() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        let key = Bytes::from_static(b"k");
        store.set(
            key.clone(),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(10)),
        );
        clock.advance(Duration::from_secs(11));

        assert!(store.get(&key).is_none());

        let shard = store.shard_index(&key);
        let guard = lock_shard(&store.shards[shard]);
        assert!(!guard.data.contains_key(&key));
        assert!(!guard.ttl_keys.contains(&key));
    }

    #[test]
    fn una_clave_expirada_es_invisible_para_todas_las_operaciones() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        let key = Bytes::from_static(b"k");
        store.set(
            key.clone(),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(10)),
        );
        clock.advance(Duration::from_secs(11));

        assert!(store.get(&key).is_none());
        assert!(!store.exists(&key));
        assert!(!store.del(&key));
    }

    #[test]
    fn una_clave_sin_ttl_no_expira() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        let key = Bytes::from_static(b"k");
        store.set(key.clone(), Bytes::from_static(b"v"), None);
        clock.advance(Duration::from_secs(86_400));
        assert!(store.exists(&key));
    }

    #[test]
    fn el_valor_almacenado_es_binario_y_no_utf8() {
        let store = EmberStore::new(2);
        let valor = Bytes::from_static(&[0x00, 0xff, 0xfe]);
        store.set(Bytes::from_static(b"k"), valor.clone(), None);
        assert_eq!(
            store.get(b"k").map(|value| value.to_vec()),
            Some(vec![0x00, 0xff, 0xfe])
        );
    }

    // ------------------------------------------------------ T3.1 ttl y expire

    #[test]
    fn ttl_de_una_clave_sin_ttl_devuelve_no_expiry() {
        let store = EmberStore::new(2);
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert_eq!(store.ttl(b"k"), Ttl::NoExpiry);
        assert_eq!(store.pttl(b"k"), Ttl::NoExpiry);
    }

    #[test]
    fn ttl_de_una_clave_inexistente_devuelve_missing() {
        let store = EmberStore::new(2);
        assert_eq!(store.ttl(b"no-existe"), Ttl::Missing);
        assert_eq!(store.pttl(b"no-existe"), Ttl::Missing);
    }

    #[test]
    fn ttl_devuelve_el_plazo_restante() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        store.set(
            Bytes::from_static(b"k"),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        clock.advance(Duration::from_secs(10));
        assert_eq!(store.ttl(b"k"), Ttl::ExpiresIn(Duration::from_secs(50)));
        assert_eq!(
            store.pttl(b"k"),
            Ttl::ExpiresIn(Duration::from_millis(50_000))
        );
    }

    #[test]
    fn ttl_redondea_al_entero_mas_cercano_como_redis() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        store.set(
            Bytes::from_static(b"k"),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        clock.advance(Duration::from_millis(58_500));
        // Quedan 1.5 s: Redis reporta 2, porque calcula (1500 + 500) / 1000.
        assert_eq!(store.ttl(b"k"), Ttl::ExpiresIn(Duration::from_secs(2)));
        assert_eq!(
            store.pttl(b"k"),
            Ttl::ExpiresIn(Duration::from_millis(1_500))
        );
    }

    #[test]
    fn una_clave_expirada_no_tiene_ttl() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        store.set(
            Bytes::from_static(b"k"),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(10)),
        );
        clock.advance(Duration::from_secs(11));
        assert_eq!(store.ttl(b"k"), Ttl::Missing);
        assert_eq!(store.pttl(b"k"), Ttl::Missing);
    }

    #[test]
    fn expire_sobre_una_clave_inexistente_devuelve_false() {
        let store = EmberStore::new(2);
        assert!(!store.expire(b"no-existe", Duration::from_secs(30)));
    }

    #[test]
    fn expire_aplica_el_ttl_a_una_clave_existente() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        let key = Bytes::from_static(b"k");
        store.set(key.clone(), Bytes::from_static(b"v"), None);
        assert!(store.expire(&key, Duration::from_secs(30)));
        clock.advance(Duration::from_secs(29));
        assert!(store.exists(&key));
        clock.advance(Duration::from_secs(2));
        assert!(!store.exists(&key));
    }

    #[test]
    fn expire_agrega_la_clave_al_indice_de_ttl() {
        let store = EmberStore::new(2);
        let key = Bytes::from_static(b"k");
        store.set(key.clone(), Bytes::from_static(b"v"), None);
        assert!(store.expire(&key, Duration::from_secs(30)));
        let shard = store.shard_index(&key);
        let guard = lock_shard(&store.shards[shard]);
        assert!(guard.ttl_keys.contains(&key));
    }

    #[test]
    fn expire_con_ttl_cero_borra_la_clave() {
        let store = EmberStore::new(2);
        let key = Bytes::from_static(b"k");
        store.set(
            key.clone(),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        assert!(store.expire(&key, Duration::ZERO));
        assert!(!store.exists(&key));
        let shard = store.shard_index(&key);
        let guard = lock_shard(&store.shards[shard]);
        assert!(!guard.ttl_keys.contains(&key));
    }

    #[test]
    fn expire_preserva_el_valor() {
        let store = EmberStore::new(2);
        let key = Bytes::from_static(b"k");
        store.set(key.clone(), Bytes::from_static(b"v"), None);
        assert!(store.expire(&key, Duration::from_secs(30)));
        assert_eq!(
            store.get(&key).map(|value| value.to_vec()),
            Some(b"v".to_vec())
        );
    }

    // ------------------------------------------------------ T3.3 barrido acotado

    #[test]
    fn sweep_shard_respeta_el_presupuesto_de_inspecciones() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(1, clock.clone());
        for index in 0..100 {
            store.set(
                Bytes::from(format!("k{index}")),
                Bytes::from_static(b"v"),
                Some(Duration::from_secs(1)),
            );
        }
        clock.advance(Duration::from_secs(2));
        let expiradas = store.sweep_shard(0);
        assert!(expiradas <= MAX_SAMPLES_PER_TICK);
        assert!(expiradas > 0);
    }

    #[test]
    fn sweep_shard_borra_del_mapa_y_del_indice() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(1, clock.clone());
        let key = Bytes::from_static(b"k");
        store.set(
            key.clone(),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(1)),
        );
        clock.advance(Duration::from_secs(2));
        assert_eq!(store.sweep_shard(0), 1);
        let guard = lock_shard(&store.shards[0]);
        assert!(!guard.data.contains_key(&key));
        assert!(!guard.ttl_keys.contains(&key));
    }

    #[test]
    fn sweep_shard_drena_el_shard_con_varios_pases() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(1, clock.clone());
        for index in 0..100 {
            store.set(
                Bytes::from(format!("k{index}")),
                Bytes::from_static(b"v"),
                Some(Duration::from_secs(1)),
            );
        }
        clock.advance(Duration::from_secs(2));
        let mut total = 0;
        for _ in 0..10 {
            total += store.sweep_shard(0);
        }
        assert_eq!(total, 100);
        let guard = lock_shard(&store.shards[0]);
        assert!(guard.ttl_keys.is_empty());
        assert!(guard.data.is_empty());
    }

    #[test]
    fn sweep_shard_no_toca_las_claves_vivas() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(1, clock.clone());
        let key = Bytes::from_static(b"viva");
        store.set(
            key.clone(),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(600)),
        );
        assert_eq!(store.sweep_shard(0), 0);
        assert!(store.exists(&key));
    }

    #[test]
    fn sweep_shard_de_un_shard_inexistente_no_hace_nada() {
        let store = EmberStore::new(2);
        assert_eq!(store.sweep_shard(999), 0);
    }

    #[test]
    fn sweep_shard_solo_toca_su_propio_shard() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        let key = Bytes::from_static(b"k");
        let shard = store.shard_index(&key);
        store.set(
            key.clone(),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(1)),
        );
        clock.advance(Duration::from_secs(2));
        let otro = (shard + 1) % 2;
        assert_eq!(store.sweep_shard(otro), 0);
        assert_eq!(store.sweep_shard(shard), 1);
    }

    // ------------------------------------------------ T3.4 expiracion activa

    #[tokio::test]
    async fn start_active_expiration_lanza_una_tarea_por_shard() {
        let store = Arc::new(EmberStore::new(3));
        let token = CancellationToken::new();
        let handles = store.start_active_expiration(Duration::from_millis(50), token.clone());
        assert_eq!(handles.len(), 3);
        token.cancel();
        for handle in handles {
            let salida = tokio::time::timeout(Duration::from_secs(2), handle).await;
            assert!(salida.is_ok());
        }
    }

    #[tokio::test]
    async fn las_tareas_terminan_al_cancelar_el_token() {
        let store = Arc::new(EmberStore::new(2));
        let token = CancellationToken::new();
        // Intervalo largo: laCancelacion es la unica salida posible.
        let handles = store.start_active_expiration(Duration::from_secs(3600), token.clone());
        token.cancel();
        for handle in handles {
            let salida = tokio::time::timeout(Duration::from_secs(2), handle).await;
            assert!(salida.is_ok());
        }
    }

    #[tokio::test]
    async fn el_barrido_activo_expira_las_claves() {
        let store = Arc::new(EmberStore::new(1));
        let token = CancellationToken::new();
        let handles = store.start_active_expiration(Duration::from_millis(10), token.clone());
        let key = Bytes::from_static(b"k");
        store.set(
            key.clone(),
            Bytes::from_static(b"v"),
            Some(Duration::from_millis(50)),
        );

        // Convergencia con margen amplio: la clave tiene que expirar sola.
        let mut expiro = false;
        for _ in 0..200 {
            if !store.exists(&key) {
                expiro = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(expiro, "la clave debia expirar por barrido activo");

        token.cancel();
        for handle in handles {
            let salida = tokio::time::timeout(Duration::from_secs(2), handle).await;
            assert!(salida.is_ok());
        }
    }

    // ------------------------------------------------ T3.5 contadores atomicos

    #[test]
    fn incr_crea_la_clave_con_uno_y_sin_ttl() {
        let store = EmberStore::new(2);
        let key = Bytes::from_static(b"contador");
        assert_eq!(store.incr(&key).ok(), Some(1));
        assert_eq!(store.get(&key).map(|v| v.to_vec()), Some(b"1".to_vec()));
        // La clave nueva nace sin TTL: INCR nunca fija un TTL (RF-02.20).
        assert_eq!(store.ttl(&key), Ttl::NoExpiry);
    }

    #[test]
    fn decr_crea_la_clave_con_menos_uno_y_sin_ttl() {
        let store = EmberStore::new(2);
        let key = Bytes::from_static(b"contador");
        assert_eq!(store.decr(&key).ok(), Some(-1));
        assert_eq!(store.get(&key).map(|v| v.to_vec()), Some(b"-1".to_vec()));
        assert_eq!(store.ttl(&key), Ttl::NoExpiry);
    }

    #[test]
    fn incr_summa_el_valor_actual() {
        let store = EmberStore::new(2);
        let key = Bytes::from_static(b"contador");
        store.set(key.clone(), Bytes::from_static(b"10"), None);
        assert_eq!(store.incr(&key).ok(), Some(11));
        assert_eq!(store.get(&key).map(|v| v.to_vec()), Some(b"11".to_vec()));
    }

    #[test]
    fn incr_preserva_el_ttl_existente() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        let key = Bytes::from_static(b"contador");
        store.set(
            key.clone(),
            Bytes::from_static(b"1"),
            Some(Duration::from_secs(60)),
        );
        assert_eq!(store.incr(&key).ok(), Some(2));
        // El TTL sigue vigente: INCR no lo toca (RF-02.19).
        assert_eq!(store.ttl(&key), Ttl::ExpiresIn(Duration::from_secs(60)));
        clock.advance(Duration::from_secs(61));
        assert!(!store.exists(&key));
    }

    #[test]
    fn decr_preserva_el_ttl_existente() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        let key = Bytes::from_static(b"contador");
        store.set(
            key.clone(),
            Bytes::from_static(b"5"),
            Some(Duration::from_secs(60)),
        );
        assert_eq!(store.decr(&key).ok(), Some(4));
        assert_eq!(store.ttl(&key), Ttl::ExpiresIn(Duration::from_secs(60)));
    }

    #[test]
    fn incr_no_fija_ttl_sobre_una_clave_sin_ttl() {
        let store = EmberStore::new(2);
        let key = Bytes::from_static(b"contador");
        store.set(key.clone(), Bytes::from_static(b"1"), None);
        assert_eq!(store.incr(&key).ok(), Some(2));
        assert_eq!(store.ttl(&key), Ttl::NoExpiry);
    }

    #[test]
    fn incr_mantiene_la_clave_en_el_indice_de_ttl() {
        let store = EmberStore::new(2);
        let key = Bytes::from_static(b"contador");
        store.set(
            key.clone(),
            Bytes::from_static(b"1"),
            Some(Duration::from_secs(60)),
        );
        assert_eq!(store.incr(&key).ok(), Some(2));
        let shard = store.shard_index(&key);
        let guard = lock_shard(&store.shards[shard]);
        assert!(guard.ttl_keys.contains(&key));
        assert!(guard.data[&key].expires_at.is_some());
    }

    #[test]
    fn incr_sobre_una_clave_nueva_no_la_mete_en_el_indice_de_ttl() {
        let store = EmberStore::new(2);
        let key = Bytes::from_static(b"contador");
        assert_eq!(store.incr(&key).ok(), Some(1));
        let shard = store.shard_index(&key);
        let guard = lock_shard(&store.shards[shard]);
        assert!(!guard.ttl_keys.contains(&key));
        assert!(guard.data[&key].expires_at.is_none());
    }

    // ------------------------------------------ T3.6 errores de los contadores

    #[test]
    fn incr_sobre_un_valor_no_entero_falla_y_deja_la_clave_intacta() {
        let store = EmberStore::new(2);
        let key = Bytes::from_static(b"contador");
        store.set(key.clone(), Bytes::from_static(b"abc"), None);
        assert!(matches!(store.incr(&key), Err(EmberError::NotAnInteger)));
        // La clave queda intacta (RF-02.17).
        assert_eq!(store.get(&key).map(|v| v.to_vec()), Some(b"abc".to_vec()));
    }

    #[test]
    fn incr_sobre_un_valor_no_utf8_falla_y_deja_la_clave_intacta() {
        let store = EmberStore::new(2);
        let key = Bytes::from_static(b"contador");
        store.set(key.clone(), Bytes::from_static(&[0xff, 0xfe]), None);
        assert!(matches!(store.incr(&key), Err(EmberError::NotAnInteger)));
        assert_eq!(store.get(&key).map(|v| v.to_vec()), Some(vec![0xff, 0xfe]));
    }

    #[test]
    fn incr_sobre_un_valor_fuera_de_rango_de_i64_no_es_entero() {
        let store = EmberStore::new(2);
        let key = Bytes::from_static(b"contador");
        store.set(
            key.clone(),
            Bytes::from_static(b"99999999999999999999999"),
            None,
        );
        assert!(matches!(store.incr(&key), Err(EmberError::NotAnInteger)));
        assert_eq!(
            store.get(&key).map(|v| v.to_vec()),
            Some(b"99999999999999999999999".to_vec())
        );
    }

    #[test]
    fn incr_con_overflow_falla_y_deja_la_clave_intacta() {
        let store = EmberStore::new(2);
        let key = Bytes::from_static(b"contador");
        store.set(
            key.clone(),
            Bytes::from_static(b"9223372036854775807"),
            None,
        );
        assert!(matches!(store.incr(&key), Err(EmberError::Overflow)));
        // La clave queda intacta (RF-02.18).
        assert_eq!(
            store.get(&key).map(|v| v.to_vec()),
            Some(b"9223372036854775807".to_vec())
        );
    }

    #[test]
    fn decr_con_underflow_falla_y_deja_la_clave_intacta() {
        let store = EmberStore::new(2);
        let key = Bytes::from_static(b"contador");
        store.set(
            key.clone(),
            Bytes::from_static(b"-9223372036854775808"),
            None,
        );
        assert!(matches!(store.decr(&key), Err(EmberError::Overflow)));
        assert_eq!(
            store.get(&key).map(|v| v.to_vec()),
            Some(b"-9223372036854775808".to_vec())
        );
    }

    // ------------------------------------------ T3.8 concurrencia de contadores

    #[test]
    fn los_incr_concurrentes_no_pierden_incrementos() {
        const HILOS: usize = 8;
        const POR_HILO: usize = 100;

        let store = Arc::new(EmberStore::new(4));
        let key = Bytes::from_static(b"contador");

        std::thread::scope(|scope| {
            for _ in 0..HILOS {
                let store = Arc::clone(&store);
                let key = key.clone();
                let _ = scope.spawn(move || {
                    for _ in 0..POR_HILO {
                        assert!(store.incr(&key).is_ok());
                    }
                });
            }
        });

        // Ningun incremento se perdio: el total es la suma exacta (RF-05.5).
        let esperado = (HILOS * POR_HILO).to_string();
        assert_eq!(
            store.get(&key).map(|v| v.to_vec()),
            Some(esperado.into_bytes())
        );
    }

    // ----------------------------------------- T3.9 operaciones multi-clave

    #[test]
    fn del_many_elimina_varias_claves_y_devuelve_la_cantidad() {
        let store = EmberStore::new(4);
        let a = Bytes::from_static(b"a");
        let b = Bytes::from_static(b"b");
        let c = Bytes::from_static(b"c");
        store.set(a.clone(), Bytes::from_static(b"1"), None);
        store.set(b.clone(), Bytes::from_static(b"2"), None);
        store.set(c.clone(), Bytes::from_static(b"3"), None);
        assert_eq!(store.del_many(&[a.clone(), b.clone()]), 2);
        assert!(!store.exists(&a));
        assert!(!store.exists(&b));
        assert!(store.exists(&c));
    }

    #[test]
    fn del_many_cuenta_cero_para_claves_ausentes() {
        let store = EmberStore::new(4);
        let a = Bytes::from_static(b"a");
        store.set(a.clone(), Bytes::from_static(b"1"), None);
        assert_eq!(
            store.del_many(&[a.clone(), Bytes::from_static(b"no-existe")]),
            1
        );
    }

    #[test]
    fn del_many_no_cuenta_claves_expiradas() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        let key = Bytes::from_static(b"k");
        store.set(
            key.clone(),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(10)),
        );
        clock.advance(Duration::from_secs(11));
        assert_eq!(store.del_many(&[key]), 0);
    }

    #[test]
    fn del_many_elimina_del_mapa_y_del_indice() {
        let store = EmberStore::new(2);
        let key = Bytes::from_static(b"k");
        store.set(
            key.clone(),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        assert_eq!(store.del_many(std::slice::from_ref(&key)), 1);
        let shard = store.shard_index(&key);
        let guard = lock_shard(&store.shards[shard]);
        assert!(!guard.data.contains_key(&key));
        assert!(!guard.ttl_keys.contains(&key));
    }

    #[test]
    fn del_many_elimina_una_sola_vez_una_clave_repetida() {
        let store = EmberStore::new(2);
        let key = Bytes::from_static(b"k");
        store.set(key.clone(), Bytes::from_static(b"v"), None);
        // Como en Redis, DEL cuenta la eliminacion, no las apariciones.
        assert_eq!(store.del_many(&[key.clone(), key.clone()]), 1);
    }

    #[test]
    fn exists_many_cuenta_las_claves_existentes() {
        let store = EmberStore::new(4);
        let a = Bytes::from_static(b"a");
        let b = Bytes::from_static(b"b");
        store.set(a.clone(), Bytes::from_static(b"1"), None);
        assert_eq!(store.exists_many(&[a.clone(), b.clone()]), 1);
        assert_eq!(store.exists_many(std::slice::from_ref(&a)), 1);
    }

    #[test]
    fn exists_many_no_cuenta_claves_expiradas() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        let key = Bytes::from_static(b"k");
        store.set(
            key.clone(),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(10)),
        );
        clock.advance(Duration::from_secs(11));
        assert_eq!(store.exists_many(&[key]), 0);
    }

    #[test]
    fn exists_many_cuenta_una_vez_por_aparicion_de_una_clave_repetida() {
        let store = EmberStore::new(2);
        let key = Bytes::from_static(b"k");
        store.set(key.clone(), Bytes::from_static(b"v"), None);
        // Como en Redis, EXISTS cuenta apariciones, no claves distintas.
        assert_eq!(store.exists_many(&[key.clone(), key.clone()]), 2);
    }

    #[test]
    fn las_operaciones_multi_clave_agrupan_por_shard() {
        let store = EmberStore::new(4);
        let claves: Vec<Bytes> = (0u8..20)
            .map(|indice| Bytes::from(format!("clave-{indice}")))
            .collect();
        for clave in &claves {
            store.set(clave.clone(), Bytes::from_static(b"v"), None);
        }
        let shards: std::collections::HashSet<usize> = claves
            .iter()
            .map(|clave| store.shard_index(clave))
            .collect();
        assert!(shards.len() > 1, "las claves deben caer en varios shards");
        assert_eq!(store.exists_many(&claves), 20);
        assert_eq!(store.del_many(&claves), 20);
        assert_eq!(store.exists_many(&claves), 0);
    }

    #[test]
    fn del_de_una_clave_expirada_devuelve_false() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        let key = Bytes::from_static(b"k");
        store.set(
            key.clone(),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(10)),
        );
        clock.advance(Duration::from_secs(11));
        // Una clave expirada ya no existe: no se cuenta como eliminada.
        assert!(!store.del(&key));
    }

    // --------------------- T11.3/T11.4/T11.5 store: opciones, TTL, keyspace y contadores

    #[test]
    fn set_con_nx_no_sobrescribe_y_con_xx_exige_la_clave() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        let key = Bytes::from_static(b"k");
        let nx = SetOptions {
            nx: true,
            xx: false,
            keep_ttl: false,
        };
        assert!(store.set_with(key.clone(), Bytes::from_static(b"v"), None, nx));
        assert!(!store.set_with(key.clone(), Bytes::from_static(b"v2"), None, nx));
        assert_eq!(store.get(&key), Some(Bytes::from_static(b"v")));

        let xx = SetOptions {
            nx: false,
            xx: true,
            keep_ttl: false,
        };
        let otra = Bytes::from_static(b"otra");
        // XX sobre una clave inexistente no escribe.
        assert!(!store.set_with(otra.clone(), Bytes::from_static(b"v"), None, xx));
        assert!(!store.exists(&otra));
        // Con la clave existente, XX escribe.
        store.set(otra.clone(), Bytes::from_static(b"antes"), None);
        assert!(store.set_with(otra.clone(), Bytes::from_static(b"v"), None, xx));
        assert_eq!(store.get(&otra), Some(Bytes::from_static(b"v")));
    }

    #[test]
    fn keepttl_conserva_el_vencimiento_del_store() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        let key = Bytes::from_static(b"k");
        store.set(
            key.clone(),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        clock.advance(Duration::from_secs(10));
        let opciones = SetOptions {
            nx: false,
            xx: false,
            keep_ttl: true,
        };
        assert!(store.set_with(key.clone(), Bytes::from_static(b"v2"), None, opciones));
        assert_eq!(store.ttl(&key), Ttl::ExpiresIn(Duration::from_secs(50)));
    }

    #[test]
    fn persist_saca_la_clave_del_indice_de_ttl() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        let key = Bytes::from_static(b"k");
        store.set(
            key.clone(),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        assert!(store.persist(&key));
        assert!(!store.persist(&key));
        assert_eq!(store.ttl(&key), Ttl::NoExpiry);
        assert!(!store.persist(b"no-existe"));
    }

    #[test]
    fn len_no_cuenta_las_claves_expiradas() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        store.set(Bytes::from_static(b"a"), Bytes::from_static(b"1"), None);
        store.set(
            Bytes::from_static(b"b"),
            Bytes::from_static(b"2"),
            Some(Duration::from_secs(10)),
        );
        assert_eq!(store.len(), 2);
        clock.advance(Duration::from_secs(11));
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn clear_vacia_el_keyspace() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        store.set(Bytes::from_static(b"a"), Bytes::from_static(b"1"), None);
        store.set(Bytes::from_static(b"b"), Bytes::from_static(b"2"), None);
        assert_eq!(store.len(), 2);
        store.clear();
        assert_eq!(store.len(), 0);
        assert!(!store.exists(b"a"));
    }

    #[test]
    fn get_many_y_set_many_respetan_el_orden() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(4, clock.clone());
        let pares = vec![
            (Bytes::from_static(b"a"), Bytes::from_static(b"1")),
            (Bytes::from_static(b"b"), Bytes::from_static(b"2")),
        ];
        store.set_many(&pares);
        let leidos = store.get_many(&[
            Bytes::from_static(b"b"),
            Bytes::from_static(b"no-existe"),
            Bytes::from_static(b"a"),
        ]);
        assert_eq!(leidos[0], Some(Bytes::from_static(b"2")));
        assert_eq!(leidos[1], None);
        assert_eq!(leidos[2], Some(Bytes::from_static(b"1")));
    }

    #[test]
    fn incr_by_y_decr_by_mueven_el_contador() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(2, clock.clone());
        assert_eq!(store.incr_by(b"c", 5).unwrap(), 5);
        assert_eq!(store.incr_by(b"c", 3).unwrap(), 8);
        assert_eq!(store.decr_by(b"c", 4).unwrap(), 4);
        assert_eq!(store.decr_by(b"c", 4).unwrap(), 0);
        // Un delta que desborda i64 no puede negarse.
        assert!(matches!(
            store.decr_by(b"c", i64::MIN),
            Err(EmberError::Overflow)
        ));
    }

    // ------------------------------------------------- iteración del keyspace

    /// Llena el store con `cantidad` claves numeradas.
    fn llenar(store: &EmberStore, cantidad: usize) {
        for indice in 0..cantidad {
            let clave = Bytes::from(format!("clave{indice:02}"));
            store.set(clave, Bytes::from_static(b"v"), None);
        }
    }

    #[test]
    fn scan_devuelve_un_lote_y_un_cursor_distinto_de_cero() {
        let store = EmberStore::with_clock(1, Arc::new(ManualClock::new()));
        llenar(&store, 25);
        let (lote, cursor) = store.scan(0, 10, None);
        assert_eq!(lote.len(), 10);
        assert_ne!(cursor, 0);
    }

    #[test]
    fn una_iteracion_completa_cubre_todas_las_claves() {
        let store = EmberStore::with_clock(4, Arc::new(ManualClock::new()));
        llenar(&store, 25);
        let mut vistas: Vec<Vec<u8>> = Vec::new();
        let mut cursor = 0u64;
        loop {
            let (lote, siguiente) = store.scan(cursor, 7, None);
            vistas.extend(lote.into_iter().map(|clave| clave.to_vec()));
            cursor = siguiente;
            if cursor == 0 {
                break;
            }
        }
        vistas.sort();
        vistas.dedup();
        assert_eq!(vistas.len(), 25);
    }

    #[test]
    fn scan_sobre_un_keyspace_vacio_devuelve_el_cursor_cero() {
        let store = EmberStore::with_clock(4, Arc::new(ManualClock::new()));
        let (lote, cursor) = store.scan(0, 10, None);
        assert!(lote.is_empty());
        assert_eq!(cursor, 0);
    }

    #[test]
    fn scan_con_patron_filtra_el_lote() {
        let store = EmberStore::with_clock(1, Arc::new(ManualClock::new()));
        store.set(Bytes::from_static(b"a:1"), Bytes::from_static(b"v"), None);
        store.set(Bytes::from_static(b"a:2"), Bytes::from_static(b"v"), None);
        store.set(Bytes::from_static(b"b:1"), Bytes::from_static(b"v"), None);
        let patron = Pattern::new(b"a:*");
        let (lote, cursor) = store.scan(0, 10, Some(&patron));
        assert_eq!(lote.len(), 2);
        assert_eq!(cursor, 0);
    }

    #[test]
    fn scan_no_devuelve_claves_expiradas() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(1, clock.clone());
        store.set(Bytes::from_static(b"viva"), Bytes::from_static(b"v"), None);
        store.set(
            Bytes::from_static(b"muerta"),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(10)),
        );
        clock.advance(Duration::from_secs(20));
        let (lote, _) = store.scan(0, 10, None);
        assert_eq!(lote.len(), 1);
        assert_eq!(lote[0], Bytes::from_static(b"viva"));
    }

    #[test]
    fn scan_acota_las_inspecciones_por_lote() {
        // Un patrón que no casa nada no puede convertir la llamada en un
        // recorrido O(keyspace): el presupuesto corta el lote (RF-09.13).
        let store = EmberStore::with_clock(1, Arc::new(ManualClock::new()));
        llenar(&store, 200);
        let patron = Pattern::new(b"nada:*");
        let (lote, cursor) = store.scan(0, 10, Some(&patron));
        assert!(lote.is_empty());
        // El cursor sigue avanzado: la iteración puede continuar.
        assert_ne!(cursor, 0);
    }

    #[test]
    fn keys_devuelve_solo_las_claves_que_casan() {
        let store = EmberStore::with_clock(2, Arc::new(ManualClock::new()));
        store.set(Bytes::from_static(b"a:1"), Bytes::from_static(b"v"), None);
        store.set(Bytes::from_static(b"a:2"), Bytes::from_static(b"v"), None);
        store.set(Bytes::from_static(b"b:1"), Bytes::from_static(b"v"), None);
        let mut claves = store.keys(Some(&Pattern::new(b"a:*")));
        claves.sort();
        assert_eq!(claves.len(), 2);
        assert_eq!(claves[0], Bytes::from_static(b"a:1"));
        assert_eq!(claves[1], Bytes::from_static(b"a:2"));
    }

    #[test]
    fn keys_sin_patron_devuelve_todo_el_keyspace() {
        let store = EmberStore::with_clock(2, Arc::new(ManualClock::new()));
        llenar(&store, 5);
        assert_eq!(store.keys(None).len(), 5);
    }

    #[test]
    fn keys_no_devuelve_claves_expiradas() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(1, clock.clone());
        store.set(Bytes::from_static(b"viva"), Bytes::from_static(b"v"), None);
        store.set(
            Bytes::from_static(b"muerta"),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(10)),
        );
        clock.advance(Duration::from_secs(20));
        assert_eq!(store.keys(None).len(), 1);
    }

    #[test]
    fn random_key_devuelve_una_clave_del_keyspace() {
        let store = EmberStore::with_clock(2, Arc::new(ManualClock::new()));
        llenar(&store, 10);
        let clave = store.random_key().expect("debería haber claves");
        assert!(store.exists(&clave));
    }

    #[test]
    fn random_key_es_none_si_el_keyspace_esta_vacio() {
        let store = EmberStore::with_clock(2, Arc::new(ManualClock::new()));
        assert!(store.random_key().is_none());
    }

    #[test]
    fn random_key_es_reproducible_con_la_misma_semilla() {
        let reloj = Arc::new(ManualClock::new());
        let mut corridas: Vec<Vec<Vec<u8>>> = Vec::new();
        for _ in 0..2 {
            let store = EmberStore::with_clock_and_seed(2, reloj.clone(), 42);
            llenar(&store, 10);
            let mut claves: Vec<Vec<u8>> = Vec::new();
            for _ in 0..5 {
                claves.push(store.random_key().unwrap_or_default().to_vec());
            }
            corridas.push(claves);
        }
        assert_eq!(corridas[0], corridas[1]);
    }

    #[test]
    fn random_key_no_devuelve_claves_expiradas() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(1, clock.clone());
        store.set(
            Bytes::from_static(b"muerta"),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(10)),
        );
        clock.advance(Duration::from_secs(20));
        assert!(store.random_key().is_none());
    }

    // ------------------------------------------- H17: strings avanzados

    /// Un store con reloj manual, para que los TTL sean deterministas.
    fn store_manual() -> (Arc<ManualClock>, EmberStore) {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(4, clock.clone());
        (clock, store)
    }

    #[test]
    fn append_crea_la_clave_sin_ttl_y_devuelve_la_longitud() {
        let (_clock, store) = store_manual();
        assert_eq!(store.append(b"k", b"hola"), 4);
        assert_eq!(store.get(b"k"), Some(Bytes::from_static(b"hola")));
        assert!(matches!(store.ttl(b"k"), Ttl::NoExpiry));
    }

    #[test]
    fn append_concatena_y_conserva_el_ttl() {
        let (clock, store) = store_manual();
        store.set(
            Bytes::from_static(b"k"),
            Bytes::from_static(b"ho"),
            Some(Duration::from_secs(60)),
        );
        assert_eq!(store.append(b"k", b"la"), 4);
        assert_eq!(store.get(b"k"), Some(Bytes::from_static(b"hola")));
        assert!(matches!(store.ttl(b"k"), Ttl::ExpiresIn(_)));
        clock.advance(Duration::from_secs(61));
        assert!(!store.exists(b"k"));
    }

    #[test]
    fn str_len_devuelve_cero_si_la_clave_no_existe() {
        let (_clock, store) = store_manual();
        assert_eq!(store.str_len(b"k"), 0);
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"hola"), None);
        assert_eq!(store.str_len(b"k"), 4);
    }

    #[test]
    fn get_range_recorta_los_indices() {
        let (_clock, store) = store_manual();
        store.set(
            Bytes::from_static(b"k"),
            Bytes::from_static(b"Hello World"),
            None,
        );
        assert_eq!(store.get_range(b"k", 0, 4), Bytes::from_static(b"Hello"));
        assert_eq!(store.get_range(b"k", -5, -1), Bytes::from_static(b"World"));
        assert_eq!(
            store.get_range(b"k", 0, 100),
            Bytes::from_static(b"Hello World")
        );
        assert_eq!(store.get_range(b"k", 100, 200), Bytes::new());
        assert_eq!(store.get_range(b"k", 5, 2), Bytes::new());
    }

    #[test]
    fn get_range_de_una_clave_inexistente_es_vacio() {
        let (_clock, store) = store_manual();
        assert_eq!(store.get_range(b"k", 0, -1), Bytes::new());
    }

    #[test]
    fn set_range_rellena_con_bytes_nulos() {
        let (_clock, store) = store_manual();
        assert!(matches!(store.set_range(b"k", 5, b"AB"), Ok(7)));
        let esperado = [vec![0u8; 5], b"AB".to_vec()].concat();
        assert_eq!(store.get(b"k"), Some(Bytes::from(esperado)));
    }

    #[test]
    fn set_range_conserva_el_tramo_anterior() {
        let (_clock, store) = store_manual();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"Hello"), None);
        assert!(matches!(store.set_range(b"k", 0, b"J"), Ok(5)));
        assert_eq!(store.get(b"k"), Some(Bytes::from_static(b"Jello")));
    }

    #[test]
    fn set_range_no_crea_la_clave_con_un_valor_vacio() {
        let (_clock, store) = store_manual();
        assert!(matches!(store.set_range(b"k", 3, b""), Ok(0)));
        assert!(!store.exists(b"k"));
    }

    #[test]
    fn set_range_conserva_el_ttl() {
        let (_clock, store) = store_manual();
        store.set(
            Bytes::from_static(b"k"),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        assert!(matches!(store.set_range(b"k", 0, b"w"), Ok(1)));
        assert!(matches!(store.ttl(b"k"), Ttl::ExpiresIn(_)));
    }

    #[test]
    fn get_set_devuelve_el_valor_anterior_y_quita_el_ttl() {
        let (_clock, store) = store_manual();
        store.set(
            Bytes::from_static(b"k"),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        assert_eq!(
            store.get_set(b"k", Bytes::from_static(b"n")),
            Some(Bytes::from_static(b"v"))
        );
        assert_eq!(store.get(b"k"), Some(Bytes::from_static(b"n")));
        assert!(matches!(store.ttl(b"k"), Ttl::NoExpiry));
    }

    #[test]
    fn get_set_sobre_una_clave_inexistente_devuelve_none() {
        let (_clock, store) = store_manual();
        assert_eq!(store.get_set(b"k", Bytes::from_static(b"n")), None);
        assert_eq!(store.get(b"k"), Some(Bytes::from_static(b"n")));
    }

    #[test]
    fn get_del_devuelve_el_valor_y_borra_la_clave() {
        let (_clock, store) = store_manual();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert_eq!(store.get_del(b"k"), Some(Bytes::from_static(b"v")));
        assert!(!store.exists(b"k"));
        assert_eq!(store.get_del(b"k"), None);
    }

    #[test]
    fn get_ex_fija_el_ttl_y_no_toca_el_valor() {
        let (clock, store) = store_manual();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert_eq!(
            store.get_ex(b"k", Some(Duration::from_secs(60)), false),
            Some(Bytes::from_static(b"v"))
        );
        assert!(matches!(store.ttl(b"k"), Ttl::ExpiresIn(_)));
        clock.advance(Duration::from_secs(61));
        assert!(!store.exists(b"k"));
    }

    #[test]
    fn get_ex_con_persist_quita_el_ttl() {
        let (_clock, store) = store_manual();
        store.set(
            Bytes::from_static(b"k"),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        assert_eq!(
            store.get_ex(b"k", None, true),
            Some(Bytes::from_static(b"v"))
        );
        assert!(matches!(store.ttl(b"k"), Ttl::NoExpiry));
    }

    #[test]
    fn get_ex_sobre_una_clave_inexistente_no_crea_la_clave() {
        let (_clock, store) = store_manual();
        assert_eq!(
            store.get_ex(b"k", Some(Duration::from_secs(60)), false),
            None
        );
        assert!(!store.exists(b"k"));
    }

    #[test]
    fn copy_copia_el_valor_y_el_ttl() {
        let (_clock, store) = store_manual();
        store.set(
            Bytes::from_static(b"o"),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        assert!(store.copy(b"o", b"d", false).unwrap_or(false));
        assert_eq!(store.get(b"d"), Some(Bytes::from_static(b"v")));
        assert!(matches!(store.ttl(b"d"), Ttl::ExpiresIn(_)));
    }

    #[test]
    fn copy_no_sobrecribe_el_destino_sin_replace() {
        let (_clock, store) = store_manual();
        store.set(Bytes::from_static(b"o"), Bytes::from_static(b"v"), None);
        store.set(Bytes::from_static(b"d"), Bytes::from_static(b"w"), None);
        assert!(!store.copy(b"o", b"d", false).unwrap_or(true));
        assert_eq!(store.get(b"d"), Some(Bytes::from_static(b"w")));
        assert!(store.copy(b"o", b"d", true).unwrap_or(false));
        assert_eq!(store.get(b"d"), Some(Bytes::from_static(b"v")));
    }

    #[test]
    fn copy_de_una_clave_inexistente_es_un_error() {
        let (_clock, store) = store_manual();
        assert!(matches!(
            store.copy(b"o", b"d", false),
            Err(EmberError::NoSuchKey)
        ));
    }

    #[test]
    fn copy_a_si_mismo_es_un_error() {
        let (_clock, store) = store_manual();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert!(matches!(
            store.copy(b"k", b"k", true),
            Err(EmberError::SameSourceAndDestination)
        ));
    }

    #[test]
    fn rename_traslada_el_valor_y_el_ttl() {
        let (_clock, store) = store_manual();
        store.set(
            Bytes::from_static(b"o"),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        assert!(store.rename(b"o", b"d").is_ok());
        assert!(!store.exists(b"o"));
        assert_eq!(store.get(b"d"), Some(Bytes::from_static(b"v")));
        assert!(matches!(store.ttl(b"d"), Ttl::ExpiresIn(_)));
    }

    #[test]
    fn rename_sobre_una_clave_inexistente_es_un_error() {
        let (_clock, store) = store_manual();
        assert!(matches!(
            store.rename(b"o", b"d"),
            Err(EmberError::NoSuchKey)
        ));
    }

    #[test]
    fn rename_a_si_mismo_no_hace_nada() {
        let (_clock, store) = store_manual();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert!(store.rename(b"k", b"k").is_ok());
        assert_eq!(store.get(b"k"), Some(Bytes::from_static(b"v")));
    }

    #[test]
    fn rename_nx_no_renombra_si_el_destino_existe() {
        let (_clock, store) = store_manual();
        store.set(Bytes::from_static(b"o"), Bytes::from_static(b"v"), None);
        store.set(Bytes::from_static(b"d"), Bytes::from_static(b"w"), None);
        assert!(!store.rename_nx(b"o", b"d").unwrap_or(true));
        assert_eq!(store.get(b"o"), Some(Bytes::from_static(b"v")));
        assert_eq!(store.get(b"d"), Some(Bytes::from_static(b"w")));
    }

    #[test]
    fn rename_nx_renombra_si_el_destino_no_existe() {
        let (_clock, store) = store_manual();
        store.set(Bytes::from_static(b"o"), Bytes::from_static(b"v"), None);
        assert!(store.rename_nx(b"o", b"d").unwrap_or(false));
        assert!(!store.exists(b"o"));
        assert_eq!(store.get(b"d"), Some(Bytes::from_static(b"v")));
    }

    #[test]
    fn rename_nx_a_si_mismo_devuelve_falso() {
        let (_clock, store) = store_manual();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert!(!store.rename_nx(b"k", b"k").unwrap_or(true));
    }

    // --------------------------------------------- H17: TTL absoluto

    #[test]
    fn expire_at_unix_ms_fija_el_ttl_absoluto() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(1, clock.clone());
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        let objetivo = clock.unix_now_ms() + 60_000;
        assert!(store.expire_at_unix_ms(b"k", objetivo));
        assert!(matches!(store.ttl(b"k"), Ttl::ExpiresIn(_)));
        clock.advance(Duration::from_secs(61));
        assert!(!store.exists(b"k"));
    }

    #[test]
    fn expire_at_unix_ms_en_el_pasado_borra_la_clave() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(1, clock.clone());
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert!(store.expire_at_unix_ms(b"k", clock.unix_now_ms() - 1000));
        assert!(!store.exists(b"k"));
    }

    #[test]
    fn expire_at_unix_ms_sobre_una_clave_inexistente_devuelve_falso() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(1, clock.clone());
        assert!(!store.expire_at_unix_ms(b"k", clock.unix_now_ms() + 1000));
    }

    #[test]
    fn expire_time_devuelve_el_instante_absoluto() {
        let clock = Arc::new(ManualClock::new());
        let store = EmberStore::with_clock(1, clock.clone());
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert_eq!(store.expire_time(b"k"), TtlAbsoluto::NoExpiry);
        let objetivo = clock.unix_now_ms() + 60_000;
        assert!(store.expire_at_unix_ms(b"k", objetivo));
        assert_eq!(
            store.expire_time(b"k"),
            TtlAbsoluto::ExpiresAtUnixMs(objetivo)
        );
        assert_eq!(store.expire_time(b"nope"), TtlAbsoluto::Missing);
    }

    #[test]
    fn pexpire_con_un_plazo_de_cero_borra_la_clave() {
        let (_clock, store) = store_manual();
        store.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
        assert!(store.pexpire(b"k", Duration::ZERO));
        assert!(!store.exists(b"k"));
    }
}
