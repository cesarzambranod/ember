# Ember

Motor de caché y base de datos clave-valor **en memoria**, en el estilo de Redis, escrito en Rust
con `tokio`.

- **Protocolo**: RESP sobre TCP en `127.0.0.1`.
- **Keyspace**: particionado en N shards independientes, cada uno con su propio lock.
- **TTL**: expiración perezosa en el acceso + barrido activo acotado en segundo plano.
- **Contadores**: `INCR`/`DECR` atómicos, sin Lost Update.
- **Ciclo de vida**: apagado ordenado con `Ctrl+C` o `SIGTERM`.
- **Camino pipelined**: `TCP_NODELAY` en cada conexión aceptada, las respuestas del lote se
  escriben **una sola vez** y el parser reutiliza el vector de argumentos de la conexión.
- **Autenticación**: `requirepass` por CLI o entorno; sin autenticar, el servidor responde
  `-NOAUTH` y no ejecuta el comando.

**Estado:** v0.3.0 publicado — 51 comandos, 436 tests. El crate esta en
[crates.io](https://crates.io/crates/ember-cache) con el nombre `ember-cache`.
En `develop`: H22 (la autenticación) y H26 (el camino pipelined) ya estan publicadas; H16,
H17 y H18 salieron en v0.3.0.

**Comparativa con Redis:** [benchmarks y brecha de comandos](BENCHMARKS.md).

## Instalación

Hay tres vías: **instalar el crate de crates.io**, **compilar desde el código fuente** o
**usar la imagen oficial de Docker**.

### Desde crates.io

```sh
cargo install ember-cache
```

El paquete instala dos binarios: `ember`, el servidor, y `ember-cache-cli`, el cliente de
linea de comandos. Para instalar solo uno:

```sh
cargo install ember-cache --bin ember
cargo install ember-cache --bin ember-cache-cli
```

### Requisitos

Rust estable (edition 2021, MSRV 1.85). Sin dependencias nativas ni de sistema: solo `bytes`,
`thiserror`, `tokio` y `tokio-util`.

### Compilar

```sh
git clone https://github.com/cesarzambranod/ember.git
cd ember
cargo build --release
```

El servidor queda en `target/release/ember` y el cliente en `target/release/ember-cache-cli`.

### Arrancar

```sh
./target/release/ember --port 6379 --shards 16
```

Ember escucha **solo en loopback** (`127.0.0.1`): no es un servicio expuesto a la red.

En desarrollo:

```sh
cargo run -- --port 6379
```

### Con Docker

La imagen oficial se publica en `ghcr.io/cesarzambranod/ember`:

```sh
docker pull ghcr.io/cesarzambranod/ember:latest
docker run --rm -p 6379:6379 ghcr.io/cesarzambranod/ember:latest
```

El puerto del contenedor es `6379`; el de la máquina es el que se mapea con `-p`. Dentro del
contenedor el servidor escucha en `0.0.0.0` (el loopback no es alcanzable desde el host), y para
cambiar la dirección o los shards se pasan los flags después del nombre de la imagen:

```sh
docker run --rm -p 6380:6379 ghcr.io/cesarzambranod/ember:latest --shards 8
```

Sin descargar nada, se puede construir la imagen en local:

```sh
docker build -t ember .
docker run --rm -p 6379:6379 ember
```

La imagen corre como usuario sin privilegios y expone solo el puerto del servidor. Como no hay
cifrado (L-7), no la publiques en una red sin firewall.

## Configuración

La precedencia es **CLI > variable de entorno > default**.

| Flag | Variable | Default | Validación |
|---|---|---|---|
| `-p`, `--port <puerto>` | `EMBER_PORT` | `6379` | `1..=65535` |
| `--bind <ip>` | `EMBER_BIND` | `127.0.0.1` | IP literal (IPv4 o IPv6) |
| `-s`, `--shards <cantidad>` | `EMBER_SHARDS` | `16` | `>= 1` |
| `--sweep-interval-ms <ms>` | `EMBER_SWEEP_INTERVAL_MS` | `100` | `>= 1` |
| `--requirepass <clave>` | `EMBER_REQUIREPASS` | — | contraseña que exigen las conexiones |
| `-h`, `--help` | — | — | imprime el uso y sale con `0` |

Se aceptan `--flag valor` y `--flag=valor`. Un flag desconocido, un valor faltante o un valor
fuera de rango se reportan por `stderr` y el proceso sale con código **2**, sin abrir el listener.

El bind por defecto es **loopback**: el servicio no queda expuesto a la red. `--bind 0.0.0.0` lo
expone a todas las interfaces **sin cifrado** (L-7): es una decisión explícita del operador, y por
eso el default no cambia. Con `--requirepass`, las conexiones tienen que autenticarse antes de
tocar el keyspace: sin autenticar, el servidor responde `-NOAUTH Authentication required.` y el
comando no se ejecuta.

La contraseña se compara sin el camino rápido del `==`, el `Debug` de la configuración la redacta
y ningún mensaje de error la incluye. La comparación delega en `EMBER_REQUIREPASS` cuando el
flag no está: es el mismo nombre para el servidor (la contraseña que exige) y para el cliente (la
contraseña que envía).

## Comandos soportados

| Comando | Respuesta | Notas |
|---|---|---|
| `PING` | `+PONG` | |
| `PING <mensaje>` | bulk string | Eco binario seguro. |
| `GET <clave>` | bulk string o `$-1` | Una clave expirada es inexistente. |
| `SET <clave> <valor>` | `+OK` | **Quita** el TTL previo, como Redis. |
| `SET <clave> <valor> EX <segundos>` | `+OK` | TTL en segundos. |
| `SET <clave> <valor> PX <milisegundos>` | `+OK` | TTL en milisegundos. |
| `SET <clave> <valor> NX` | `+OK` / bulk nil | Solo escribe si la clave **no** existe. |
| `SET <clave> <valor> XX` | `+OK` / bulk nil | Solo escribe si la clave **existe**. |
| `SET <clave> <valor> KEEPTTL` | `+OK` | Conserva el TTL previo de la clave. |
| `DEL <clave> [<clave> ...]` | entero | Cantidad de claves efectivamente eliminadas. |
| `EXISTS <clave> [<clave> ...]` | entero | Cantidad de claves existentes. |
| `TTL <clave>` | entero | Segundos restantes, redondeados al entero más cercano; `-1` sin TTL, `-2` inexistente. |
| `PTTL <clave>` | entero | Milisegundos restantes; mismos sentinelas. |
| `EXPIRE <clave> <segundos>` | `:1` / `:0` | Con TTL ≤ 0 **borra** la clave y devuelve `:1`. |
| `INCR <clave>` | entero | Crea la clave con `1` si no existe; preserva el TTL. |
| `DECR <clave>` | entero | Crea la clave con `-1` si no existe; preserva el TTL. |
| `INCRBY <clave> <delta>` | entero | Suma el delta al contador. |
| `DECRBY <clave> <delta>` | entero | Resta el delta al contador. |
| `PERSIST <clave>` | `:1` / `:0` | Quita el TTL de la clave. |
| `TYPE <clave>` | simple string | `string`, `hash` o `none`. |
| `DBSIZE` | entero | Cantidad de claves del keyspace; las expiradas no cuentan. |
| `FLUSHDB` | `+OK` | Borra todas las claves. |
| `MGET <clave> [<clave> ...]` | array | Un elemento por clave, en el orden pedido; `$-1` para las inexistentes. |
| `MSET <clave> <valor> [<clave> <valor> ...]` | `+OK` | Escribe varias claves de una vez. |
| `SCAN <cursor> [MATCH <patrón>] [COUNT <n>]` | array | Cursor (bulk string) y lote de claves; `COUNT` es una pista (10 por defecto). |
| `KEYS <patrón>` | array | Todas las claves que casan con el patrón. O(keyspace). |
| `RANDOMKEY` | bulk string o `$-1` | Una clave al azar del keyspace; bulk nil si está vacío. |
| `APPEND <clave> <valor>` | entero | Longitud del valor tras el apend; **conserva** el TTL. |
| `STRLEN <clave>` | entero | Longitud del valor; `0` si la clave no existe. |
| `GETRANGE <clave> <inicio> <fin>` | bulk string | Tramo del valor; los índices negativos cuentan desde el final. Una clave inexistente devuelve un bulk **vacío**. |
| `SETRANGE <clave> <offset> <valor>` | entero | Escribe por tramos y rellena con bytes nulos; devuelve la longitud resultante. |
| `GETSET <clave> <valor>` | bulk string o `$-1` | Devuelve el valor anterior y escribe el nuevo; **quita** el TTL. |
| `GETDEL <clave>` | bulk string o `$-1` | Devuelve el valor y **borra** la clave. |
| `GETEX <clave> [EX <s> \| PX <ms> \| PERSIST]` | bulk string o `$-1` | Lee el valor y ajusta el TTL; `PERSIST` lo quita. |
| `COPY <origen> <destino> [REPLACE]` | `:1` / `:0` | Copia el valor y el TTL; `REPLACE` sobrescribe el destino. |
| `RENAME <origen> <destino>` | `+OK` | Traslada el valor y el TTL; sobrescribe el destino. |
| `RENAMENX <origen> <destino>` | `:1` / `:0` | Renombra solo si el destino no existe. |
| `EXPIREAT <clave> <segundos-unix>` | `:1` / `:0` | TTL **absoluto** en segundos Unix; un instante pasado borra la clave. |
| `PEXPIREAT <clave> <milisegundos-unix>` | `:1` / `:0` | TTL absoluto en milisegundos Unix. |
| `PEXPIRE <clave> <milisegundos>` | `:1` / `:0` | TTL relativo en milisegundos; con `≤ 0` borra la clave. |
| `EXPIRETIME <clave>` | entero | Instante de expiración en segundos Unix; `-1` sin TTL, `-2` inexistente. |
| `PEXPIRETIME <clave>` | entero | Instante de expiración en milisegundos Unix; mismos sentinelas. |
| `HSET <clave> <campo> <valor> [<campo> <valor> ...]` | entero | Cantidad de campos **nuevos**: los que ya existían se sobrescriben y no cuentan. |
| `HMSET <clave> <campo> <valor> [<campo> <valor> ...]` | `+OK` | Escribe varios campos de una vez. |
| `HSETNX <clave> <campo> <valor>` | `:1` / `:0` | Escribe el campo solo si **no** existe; si ya existe, la clave queda intacta. |
| `HGET <clave> <campo>` | bulk string o `$-1` | Valor del campo; bulk nil si el campo no existe. |
| `HMGET <clave> <campo> [<campo> ...]` | array | Un elemento por campo, en el orden pedido; `$-1` para los que no existen. |
| `HDEL <clave> <campo> [<campo> ...]` | entero | Cantidad de campos borrados. Con el **último**, la clave desaparece del keyspace. |
| `HEXISTS <clave> <campo>` | `:1` / `:0` | Indica si el hash tiene ese campo. |
| `HLEN <clave>` | entero | Cantidad de campos del hash; `0` si la clave no existe. |
| `HSTRLEN <clave> <campo>` | entero | Longitud del valor del campo; `0` si el campo no existe. |
| `HKEYS <clave>` | array | Los campos del hash, **ordenados por bytes**. |
| `HVALS <clave>` | array | Los valores del hash, en el mismo orden que `HKEYS`. |
| `HGETALL <clave>` | array | Campo y valor alternados, **ordenados por bytes**. |
| `HINCRBY <clave> <campo> <delta>` | entero | Incrementa el contador del campo; lo crea si no existe. |
| `HSCAN <clave> <cursor> [MATCH <patrón>] [COUNT <n>]` | array | Cursor (bulk string) y lote de campos; `COUNT` es una pista (10 por defecto). |
| `AUTH <contraseña>` | `+OK` / `-ERR invalid password` | Autentica la conexión; solo hace falta si el servidor exige contraseña. |

`EX` y `PX` juntos son un error de sintaxis, y `NX` y `XX` también son excluyentes
entre sí. Como en Redis, un `SET` con argumentos de más o con una opción sin valor responde
`-ERR syntax error`. Con `NX` o `XX` la respuesta es `+OK` si se escribe y bulk nil
(`$-1`) si no, y en ese caso la clave queda intacta.

Un **hash** es un mapa de campo a valor. La clave del keyspace puede ser un string o un
hash, nunca las dos cosas: si un comando de string o de contador se encuentra con un hash,
responde `-WRONGTYPE Operation against a key holding the wrong kind of value` y el hash
queda intacto. Es uno de los dos errores de Ember con un código propio (`WRONGTYPE` y
`NOAUTH`); el resto usa `-ERR`.

`HSET` devuelve la cantidad de campos **nuevos** y `HMSET` devuelve `+OK`. `HGETALL`,
`HKEYS`, `HVALS` y `HSCAN` devuelven los campos **ordenados por bytes**: la respuesta es
reproducible y el cursor de `HSCAN` —la posición dentro de esos campos— es reanudable
(L-14).

`INCR`/`DECR` (y `INCRBY`/`DECRBY`) sobre un valor que no es un entero devuelven
`-ERR value is not an integer or out of range`, y un desborde del rango de `i64` devuelve
`-ERR increment or decrement would overflow`; en ambos casos la clave no se modifica.

El **TTL absoluto** (`EXPIREAT`, `PEXPIREAT`, `EXPIRETIME`, `PEXPIRETIME`) habla en instantes
Unix. Ember sigue expirando con un reloj **monotónico**: la conversión vive aislada en
`src/reloj.rs`, el único módulo del crate que lee la hora del sistema, y el barrido de
invariantes lo verifica (RNF-02.4).

`COPY` y `RENAME` tocan dos claves que pueden estar en shards distintos: son atómicos dentro de
un shard y **no** entre shards (L-1), como `DEL`/`EXISTS` multi-clave. `RENAME` de una clave
inexistente responde `-ERR no such key`, y `COPY` con origen y destino iguales responde
`-ERR source and destination objects are the same`.

## Ejemplos

Con `redis-cli`:

```sh
redis-cli -p 6379 ping            # PONG
redis-cli -p 6379 set k v ex 60   # OK
redis-cli -p 6379 ttl k           # (integer) 60
redis-cli -p 6379 incr contador   # (integer) 1
redis-cli -p 6379 get k           # "v"
redis-cli -p 6379 del k           # (integer) 1
redis-cli -p 6379 set n v nx       # (integer) 1
redis-cli -p 6379 type k           # string
redis-cli -p 6379 mget k no-existe  # 1) "v" 2) (nil)
redis-cli -p 6379 hset h campo valor  # (integer) 1
redis-cli -p 6379 hgetall h          # 1) "campo" 2) "valor"
```

Con el cliente propio:

```sh
ember-cache-cli --port 6379 PING             # PONG
ember-cache-cli --port 6379 SET clave valor  # OK
ember-cache-cli --port 6379 GET clave        # valor
ember-cache-cli --port 6379 INCR contador    # 1
ember-cache-cli --port 6379 DEL clave        # 1
ember-cache-cli --port 6379 TYPE clave       # string
```

## Iteración del keyspace

`SCAN` recorre el keyspace por lotes, con un cursor opaco: el servidor devuelve el cursor y el
cliente lo reenvía hasta que vuelve a ser `0`.

```sh
ember-cache-cli --port 6379 SCAN 0 COUNT 10
ember-cache-cli --port 6379 SCAN 0 MATCH 'usuario:*'
ember-cache-cli --port 6379 KEYS 'usuario:*'
ember-cache-cli --port 6379 RANDOMKEY
```

- `SCAN <cursor> [MATCH <patrón>] [COUNT <n>]` devuelve un array de dos elementos: el cursor y el
  lote de claves. `COUNT` es una pista (10 por defecto) y `MATCH` filtra por patrón glob.
- `KEYS <patrón>` devuelve **todas** las claves que casan: es O(keyspace) y no se recomienda en
  producción. `SCAN` es la alternativa.
- `RANDOMKEY` devuelve una clave al azar del keyspace, o bulk nil si el keyspace está vacío.

El patrón es el glob de Redis: `*` (cualquier secuencia), `?` (un carácter), `[abc]`, `[^abc]`,
`[a-z]` y `\` como escape. La comparación es byte a byte.

La iteración es **débilmente consistente**, como en Redis: una clave agregada durante el
recorrido puede no aparecer, y una clave presente durante todo el recorrido no se omite salvo
que el keyspace cambie bajo ella. Las claves expiradas son invisibles y se purgan al
recorrerlas.

## Órdenes inline

Además del array RESP, el servidor acepta una **orden inline**: una línea de texto plano
terminada en `\r\n`, como la que manda el `redis-cli` en modo interactivo.

```sh
printf 'PING\r\n' | nc 127.0.0.1 6379
```

Un argumento puede ir entre comillas dobles —dentro, el blanco es literal— y `\` escapa
el byte siguiente. Una línea en blanco se ignora: no produce respuesta. Una línea de más de
64 KiB es un error de protocolo y cierra la conexión.
## Cliente de linea de comandos

El paquete trae tambien el binario `ember-cache-cli`, un cliente propio para hablar con un
servidor Ember sin depender de `redis-cli`:

```sh
# Una orden por invocacion
ember-cache-cli --port 6379 PING
ember-cache-cli --port 6379 SET clave valor
ember-cache-cli --port 6379 MGET clave otra

# Un REPL: lee ordenes hasta EOF o QUIT
ember-cache-cli --port 6379

# Modo pipe: los frames crudos, para encadenar procesos
echo PING | ember-cache-cli --port 6379 --pipe
```

Desde el codigo fuente, el equivalente es `cargo run --bin ember-cache-cli -- <args>`.

| Flag | Que hace |
|---|---|
| `-p`, `--port <puerto>` | Puerto del servidor (default: `6379`). |
| `--host <host>` | Direccion del servidor (default: `127.0.0.1`). |
| `--url <url>` | `redis://<host>:<puerto>`; tiene prioridad sobre `--host` y `--port`. |
| `--raw` | Muestra el frame crudo de la respuesta, sin interpretarlo. |
| `--pipe` | Lee ordenes de `stdin` y escribe los frames crudos. |
| `-h`, `--help` | Imprime la ayuda y sale con `0`. |

La salida es inline, como la del `redis-cli`: `PONG`, `OK`, `1`, el valor del bulk
string y `(nil)` para las claves inexistentes. Los enteros se muestran como numeros simples
(`1`) y no como `(integer) 1`; los arrays se muestran con una linea numerada por elemento,
como el `redis-cli` interactivo. El codigo de salida es `0` si todo fue bien, `1` si el
servidor respondio con error o fallo la conexion y `2` si hay un error de uso.

No agrega dependencias: el cliente reutiliza el framing de `protocol.rs`.

## Arquitectura

```
main.rs       config (CLI > env > defaults) · bind · apagado ordenado
  │
  ├── server.rs    listener en 127.0.0.1 · una tarea por conexión · JoinSet
  ├── lib.rs       handle_client: framing RESP y bucle de lectura/escritura
  ├── commands.rs  enum Command · parse_command · execute_command
  ├── store.rs     N shards · TTL · contadores atómicos · reloj inyectable
  ├── protocol.rs  framing incremental y encoders de respuesta
  ├── reloj.rs     reloj de pared (la única lectura de `SystemTime` del crate)
  └── error.rs     taxonomía de errores
```

- **Shards**: el keyspace se reparte con FNV-1a; cada shard tiene su propio `Mutex` y su propio
  índice de claves con TTL. No existe ningún lock global que cubra el keyspace.
- **TTL**: la expiración es perezosa en el acceso y activa en segundo plano, con un sweeper por
  shard y un presupuesto acotado de inspecciones por tick.
- **Reloj inyectable**: el store recibe un `Clock`; en producción es el reloj del sistema y en los
  tests uno manual, así los tiempos de expiración son deterministas y no dependen de `sleep`.
  La expiración es siempre **monotónica**; el reloj de pared (`src/reloj.rs`) solo convierte los
  instantes absolutos que pide el TTL absoluto.
- **Contadores**: leer, parsear y escribir ocurren bajo el mismo lock del shard, con
  `checked_add`/`checked_sub`: dos incrementos concurrentes no se pierden.
- **Protocolo**: el parser es incremental; un frame incompleto no descarta ni un byte del buffer.

## Límites conocidos

- **L-1**: `DEL`/`EXISTS` con varias claves son atómicos **dentro de cada shard**, no entre shards.
- **L-4**: **no hay límite de memoria ni eviction**: un `SET` grande nunca se rechaza y el store
  crece hasta quedarse sin memoria.
- **L-5**: no hay persistencia: al reiniciar se pierde todo.
- **L-7**: no hay **TLS**: el bind es loopback por defecto, pero `--bind` puede exponer el servicio
  a la red sin cifrado. H22 cierra la autenticación (`requirepass`); el cifrado en tránsito queda
  pendiente.
- **L-9**: un cliente lento acota su propia conexión (buffer de salida), pero el socket no tiene
  timeout de lectura.
- **L-11**: `SCAN` ordena las claves de cada shard en cada llamada: `O(m log m)` por shard.
- **L-12**: `KEYS` es O(keyspace) y devuelve el keyspace entero: no se recomienda en producción.
- **L-13**: el TTL absoluto se traduce con la hora del sistema: un `EXPIREAT` calculado por el
  cliente puede quedar desfasado si el reloj del sistema se mueve. Los TTL ya fijados siguen
  siendo monotónicos.
- **L-14**: `HGETALL`, `HKEYS`, `HVALS` y `HSCAN` ordenan los campos del hash: `O(n log n)`
  por llamada, con `n` la cantidad de campos.
- **L-15**: cada respuesta se serializa en un `Bytes` propio: hay una alocación por comando en el
  camino de escritura.

La lista completa, con severidad y plan para cada punto, está en el paquete de spec local:
`specs/design.md` § 11. Ese directorio **no se versiona**: es documentación de trabajo del MVP.

## Desarrollo

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets
cargo test --doc
cargo doc --no-deps
```

La suite cubre los tests unitarios del store, de los comandos y del protocolo, las suites de
integración (`tests/resp_protocol.rs`, `tests/tcp_integration.rs`, `tests/pipelining.rs`,
`tests/auth.rs`, `tests/graceful_shutdown.rs`, `tests/cli.rs`) y un barrido de invariantes
(`tests/invariants.rs`) que comprueba de forma estructural que no haya `unwrap` en runtime, ni
lock global, ni `await` dentro de una sección crítica, ni dependencias de más.

## Changelog

Los cambios de cada versión están en [CHANGELOG.md](CHANGELOG.md).

## Licencia

MIT. Ver `LICENSE`.
