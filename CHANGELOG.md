# Changelog

Registro de los cambios de Ember. El formato sigue
[Keep a Changelog](https://keepachangelog.com/es-ES/1.1.0/) y el versionado
[semántico](https://semver.org/lang/es/).

## Unreleased

### Added

- **H22 — La autenticación del servidor** ([#29](https://github.com/cesarzambranod/ember/pull/29)):
  `requirepass` por la CLI (`--requirepass`) o por el entorno (`EMBER_REQUIREPASS`). Con
  contraseña configurada, una conexión sin autenticar recibe `-NOAUTH Authentication required.` y
  el comando **no** se ejecuta; `AUTH <contraseña>` responde `+OK` con la contraseña correcta y
  `-ERR invalid password` con la incorrecta, y la conexión queda habilitada mientras viva. El
  cliente `ember-cache-cli` se autentica al conectar con `--requirepass`. La contraseña se
  compara sin el camino rápido del `==` (para que el prefijo correcto no se filtre por
  temporización) y el `Debug` de la configuración la redacta.
- **H26 — El camino pipelined** ([#28](https://github.com/cesarzambranod/ember/pull/28)): las
  conexiones aceptadas usan `TCP_NODELAY`, las respuestas de un lote se acumulan en un buffer y
  se escriben **una sola vez** por lote (con tope de 64 KB), el parser escribe los argumentos en
  un vector que la conexión reutiliza y el buffer de entrada de la conexión arranca en 64 KB.
  Con pipelining, Ember pasa de 15 k a 337 k ops/s con un cliente (22×) y alcanza a Redis 7.4
  con 50 clientes: el techo era el algoritmo de Nagle, no el store. La medición vive en
  `scripts/benchmark_pipelined.py` y en `BENCHMARKS.md`.

### Changed

**Ruptura de API de la biblioteca.** `handle_client` gana un parámetro: el `Arc<Credencial>` del
servidor. `Config` gana el campo `requirepass` y su `Debug` es manual, para poder redactar la
contraseña. Sin `--requirepass`, el servidor y el cliente se comportan exactamente igual que antes.

**Ruptura de API de la biblioteca (H26).** `protocol::try_parse_command` desaparece: el parser pasa a
ser el tipo `protocol::Parser`, que se crea por conexión y reutiliza el vector de argumentos;
los argumentos del comando parseado se leen en `Parser::args()` y `ComandoLeido::Orden` ya no
lleva los argumentos dentro. El atajo `protocol::try_parse_array_of_bulk_strings` sigue igual.
El **servidor** y el **cliente** no cambian de comportamiento: la ruptura es solo para quien use
la biblioteca como biblioteca.

## 0.3.0 - 2026-12-21

Tercer release de Ember. Suma tres historias de Redis que faltaban —la iteración del
keyspace, la familia de strings con TTL absoluto y la familia hash— y consolida el crate
como `ember-cache` 0.3.0.

Estado del release: 50 comandos, 404 tests, sin dependencias fuera de `bytes`, `thiserror`,
`tokio` y `tokio-util`. El crate publica dos binarios: `ember` (el servidor) y
`ember-cache-cli` (el cliente); la biblioteca conserva el nombre `ember`.

**Ruptura de API de la biblioteca.** El valor de una clave del store pasó de ser un `Bytes`
a ser el enum `Valor` (`Texto` o `Hash`), y nueve accesores (`set_with`, `get_many`,
`set_many`, `append`, `str_len`, `get_range`, `get_set`, `get_del`, `get_ex`) ahora
devuelven `Result` para poder rechazar un hash con `Err(EmberError::WrongType)`. El
**servidor** y el **cliente** no cambian de comportamiento: la ruptura es solo para quien
use la biblioteca como biblioteca. Por eso el release es **0.3.0** y no 0.2.1.

### Added

- **H18 — La familia hash** ([#25](https://github.com/cesarzambranod/ember/pull/25)):
  `HSET`, `HGET`, `HDEL`, `HEXISTS`, `HLEN`, `HGETALL`, `HMGET`, `HMSET`, `HINCRBY` y `HSCAN`,
  más `HSETNX`, `HKEYS`, `HVALS` y `HSTRLEN`, con la semántica de Redis. El hash **no** es un
  segundo keyspace: el valor de una clave es un string o un hash, nunca las dos cosas, así que
  la expiración, el índice de TTL, el barrido, `DEL`, `EXISTS`, `TTL`, `DBSIZE`, `KEYS` y
  `SCAN` funcionan igual que con un string. Un comando de string o de contador que se
  encuentra con un hash responde
  `-WRONGTYPE Operation against a key holding the wrong kind of value`: es el primer error de
  Ember con un código propio, el resto usa `-ERR`. `HGETALL`, `HKEYS`, `HVALS` y `HSCAN`
  devuelven los campos ordenados por bytes, lo que hace la respuesta reproducible y el cursor
  de `HSCAN` reanudable (L-14).
- **H17 — Strings avanzados y TTL absoluto** ([#24](https://github.com/cesarzambranod/ember/pull/24)):
  la familia de strings de Redis (`APPEND`, `STRLEN`, `GETRANGE`, `SETRANGE`, `GETSET`, `GETDEL`,
  `GETEX`), la de copiar y renombrar (`COPY`, `RENAME`, `RENAMENX`) y la de TTL absoluto
  (`EXPIREAT`, `PEXPIREAT`, `PEXPIRE`, `EXPIRETIME`, `PEXPIRETIME`), con la semántica exacta de
  Redis. El TTL absoluto habla en instantes Unix, así que la conversión vive aislada en el
  módulo nuevo `src/reloj.rs`: la expiración sigue siendo monotónica y ese módulo es el único
  que lee la hora del sistema.
- **H16 — Iteración del keyspace: `SCAN`, `KEYS` y `RANDOMKEY`, y órdenes inline** ([#23](https://github.com/cesarzambranod/ember/pull/23)):
  `SCAN` con cursor opaco, `MATCH` y `COUNT`; `KEYS` con patrón glob; y `RANDOMKEY`, que
  sortea una clave uniforme del keyspace con un generador propio (sin dependencias nuevas).
  El glob de Redis (`*`, `?`, `[abc]`, `[^abc]`, `[a-z]` y escapes) vive en el módulo nuevo
  `src/pattern.rs`. El protocolo además acepta **órdenes inline** —una línea de texto plano,
  como la que manda el `redis-cli` en modo interactivo— y una línea en blanco se ignora sin
  responder.

### Changed

- El valor de una clave del store pasó de ser un `Bytes` a ser un enum con las variantes `Texto`
  y `Hash`. Los accesores que pueden encontrarse con un hash devuelven
  `Err(EmberError::WrongType)` en lugar de un valor: es un cambio de la API de la biblioteca.
- Un prefijo que no sea `*` ya no es un error de protocolo: es una orden inline. Un array RESP
  malformado sigue siéndolo.
- El barrido de invariantes ahora exige que el reloj de pared (`SystemTime`) aparezca **solo** en
  `src/reloj.rs`, y con una única lectura: la excepción es más estrecha que antes.

## 0.2.0 - 2026-12-20

Segundo release de Ember. El crate pasa a publicarse en crates.io con el nombre
**`ember-cache`** —el nombre `ember` ya estaba ocupado— y suma el primer lote de comandos
de Redis que faltaban, un cliente de linea de comandos propio y la imagen oficial de Docker.

Estado del release: 18 comandos, 240 tests, sin dependencias fuera de `bytes`, `thiserror`,
`tokio` y `tokio-util`. El crate publica dos binarios: `ember` (el servidor) y
`ember-cache-cli` (el cliente); la biblioteca conserva el nombre `ember`.

### Added

- **H11 — Instalación documentada, metadata del crate y CI** ([#15](https://github.com/cesarzambranod/ember/pull/15), `15b5461`):
  sección `## Instalación` en el README (solo código fuente, sin inventar vías que no
  existen), metadata de publicación en `Cargo.toml` (`readme`, `repository`,
  `keywords`, `rust-version`) y un workflow de CI con fmt, clippy, tests, doc-tests,
  documentación sin warnings y un smoke test que arranca el binario y le manda un `PING` por RESP.

- **H12 — Dirección de escucha configurable con default loopback** ([#16](https://github.com/cesarzambranod/ember/pull/16), `fcfe9ef`):
  `--bind` / `EMBER_BIND` (solo IPs literales) con default `127.0.0.1`,
  `ConfigError::NotAnAddress` y la advertencia de que exponer el bind deja el servicio sin
  `AUTH` ni cifrado.

- **H13 — Imagen oficial de Docker y pipeline de publicación** ([#17](https://github.com/cesarzambranod/ember/pull/17), `d82fea3`):
  `Dockerfile` multi-etapa (usuario sin privilegios, `EXPOSE 6379`) y un workflow que
  publica en GHCR al taguear y en Docker Hub si existen los secretos, con smoke test del
  contenedor.

- **H14 — Comparativa con Redis 7.4, benchmark y tablero de pendientes** ([#18](https://github.com/cesarzambranod/ember/pull/18), `1b54464`):
  `BENCHMARKS.md` versionado con la medición, el catálogo real de Redis 7.4.12 (250 comandos
  + 129 subcomandos) y un tablero con las historias pendientes.

- **H15 — Lote 1 de los comandos que faltaban** ([#19](https://github.com/cesarzambranod/ember/pull/19)): `SET` con `NX`, `XX` y `KEEPTTL`,
  `PERSIST`, `TYPE`, `DBSIZE`, `FLUSHDB`, `INCRBY`, `DECRBY`, `MGET` y `MSET`,
  con la semántica de Redis: respuestas byte a byte, `NX`/`XX` dejan la clave intacta si la
  condición no se cumple y responden bulk nil en lugar de `+OK`, y `KEEPTTL`
  conserva el vencimiento previo de la clave.
- **`scripts/benchmark_crud.py`**: cliente RESP propio, sin dependencias, para medir el CRUD
  secuencial contra Ember y contra Redis con los mismos parámetros.

- **H30 — Cliente de linea de comandos `ember-cache-cli`** ([#20](https://github.com/cesarzambranod/ember/pull/20)): un binario que habla RESP
  por TCP con los comandos que Ember soporta: una orden por invocacion, un REPL, el modo
  `--pipe` (frames crudos) y el modo `--raw`. La salida es inline como la del
  `redis-cli` y los codigos de salida son `0` (ok), `1` (error del servidor) y
  `2` (error de uso). Sin dependencias nuevas: el cliente reutiliza el framing de
  `protocol.rs`.

### Changed

- El paquete se publica como **`ember-cache`**: el nombre `ember` ya estaba tomado en
  crates.io. La biblioteca sigue llamandose `ember` y los binarios son `ember` (servidor) y
  `ember-cache-cli` (cliente), para no romper el `Dockerfile` ni los scripts que los invocan.

- Un `SET` con argumentos de más responde `-ERR syntax error` en lugar de un error de
  aridad, como en Redis (desviación #19).

## 0.1.0 - 2026-12-17

Primer release del MVP: Ember, un motor de caché y base de datos clave-valor **en memoria**, al
estilo de Redis, escrito en Rust con `tokio`. La entrega se hizo por historias (H1–H10), cada una
mergeada por squash en `develop`; el release se promovió a `main` con el PR de Develop.

Estado del release: 10 comandos, 191 tests, sin dependencias fuera de `bytes`, `thiserror`,
`tokio` y `tokio-util`.

### Added

- **H1 — Bootstrap del crate y taxonomía de errores** ([#1](https://github.com/cesarzambranod/ember/pull/1), `34bdfda`): crate
  `ember` con edition 2021 y `#![forbid(unsafe_code)]`, más el enum `EmberError` con la taxonomía
  de fallos del runtime (configuración, protocolo, aridad y store) que más tarde se tradujo a
  frames `-ERR`.

- **H2 — Framing RESP incremental y encoders** ([#2](https://github.com/cesarzambranod/ember/pull/2), `79beaeb`): parser
  incremental que nunca descarta los bytes de un frame incompleto, con `MAX_BULK_LEN` validado
  antes de leer el payload, y los encoders de respuesta (`+simple`, `-error`, `:integer`, `$bulk`,
  `*array`).

- **H3 — Store particionado con reloj inyectable** ([#5](https://github.com/cesarzambranod/ember/pull/5), `b52c0a0`): keyspace
  repartido en N shards con FNV-1a, cada uno con su propio `Mutex` y sin lock global, más un
  `Clock` inyectable que vuelve deterministas los tiempos de expiración en los tests.

- **H4 — TTL, `EXPIRE` y expiración activa acotada** ([#6](https://github.com/cesarzambranod/ember/pull/6), `259f84e`):
  expiración perezosa en el acceso más un sweeper por shard con presupuesto acotado de
  inspecciones por tick (`MAX_SAMPLES_PER_TICK = 32`, `MissedTickBehavior::Skip`), reloj monotónico
  (`Instant`, nunca `SystemTime`) y `Ttl` como enum de tres estados.

- **H5 — Contadores atómicos y operaciones multi-clave** ([#7](https://github.com/cesarzambranod/ember/pull/7), `67daf37`):
  `INCR`/`DECR` con `checked_add`/`checked_sub` dentro de una sola sección crítica (sin Lost Update
  ni overflow silencioso) y con preservación del TTL, más `DEL`/`EXISTS` multi-clave agrupados por
  shard.

- **H6 — Parsing y ejecución de comandos** ([#9](https://github.com/cesarzambranod/ember/pull/9), `a190698`): `enum Command` con
  los 10 comandos del MVP, `parse_command` (insensible a mayúsculas y con la aridad validada antes
  de tocar el store) y `execute_command`, que devuelve frames RESP ya serializados.

- **H7 — Bucle de conexión con pipelining** ([#10](https://github.com/cesarzambranod/ember/pull/10), `361c4e5`): `handle_client`
  con `split`, `BytesMut` + `read_buf`, `BufWriter` y `select!` con `biased`; pipelining respondido
  en orden y flush por lote.

- **H8 — Proceso, configuración, listener y apagado ordenado** ([#11](https://github.com/cesarzambranod/ember/pull/11), `e550d65`):
  precedencia CLI > variable de entorno > default con validación de rangos, listener en loopback
  con una tarea por conexión en un `JoinSet`, y apagado ordenado ante `Ctrl+C` o `SIGTERM` con
  timeout acotado.

- **H9 — Integración sobre TCP real** ([#12](https://github.com/cesarzambranod/ember/pull/12), `716fb36`): suite de integración que
  habla RESP sobre un socket TCP real, con el protocolo cubierto byte a byte y la suite de apagado
  ordenada.

- **H10 — Cierre de calidad, invariantes y README** ([#13](https://github.com/cesarzambranod/ember/pull/13), `e0ea548`): barrido de
  invariantes reproducible que comprueba estructuralmente que no haya `unwrap`, `expect` ni
  `panic!` en runtime, ni lock global, ni `await` dentro de una sección crítica, ni dependencias de
  más; y `README.md` con el uso, la configuración y los límites conocidos.
