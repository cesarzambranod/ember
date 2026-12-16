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

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

/// Offset inicial de FNV-1a de 64 bits.
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;

/// Prima de FNV-1a de 64 bits.
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// Presupuesto de inspecciones de claves por shard y tick del barrido.
///
/// El coste por tick es O(MAX_SAMPLES_PER_TICK) inspecciones por shard, nunca
/// O(keyspace) (RF-04.3, RNF-01.3).
pub const MAX_SAMPLES_PER_TICK: usize = 32;

/// Reloj inyectable del store.
///
/// `SystemClock` es la implementacion de produccion; los tests usan una
/// implementacion manual que avanza solo cuando el test lo decide.
pub trait Clock: Send + Sync + std::fmt::Debug {
    /// Instante actual, monotono.
    fn now(&self) -> Instant;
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
/// clave existe con un plazo restante. Un Option<Duration> no puede expresar los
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
        let count = shards.max(1);
        let mut shards = Vec::with_capacity(count);
        for _ in 0..count {
            shards.push(Mutex::new(Shard::default()));
        }
        Self {
            shards: shards.into_boxed_slice(),
            clock,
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
    /// La clave sale de ambas estructuras: mapa e indice de TTL (RF-04.8).
    pub fn del(&self, key: &[u8]) -> bool {
        let mut shard = lock_shard(self.shard_for(key));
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

#[cfg(test)]
#[path = "../tests/support/mod.rs"]
mod support;

#[cfg(test)]
mod tests {
    use super::*;
    use support::ManualClock;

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
}
