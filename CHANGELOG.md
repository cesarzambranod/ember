# Changelog

Registro de los cambios de Ember. El formato sigue
[Keep a Changelog](https://keepachangelog.com/es-ES/1.1.0/) y el versionado
[semántico](https://semver.org/lang/es/).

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
