# Benchmarks

Ember contra Redis 7.4: mismo cliente, misma máquina, mismos parámetros.

## Metodología

- **Redis 7.4.12** en un contenedor (podman, `--network host`), escuchando en `127.0.0.1:6379`,
  sin persistencia (`--save '' --appendonly no`).
- **Ember 0.1.0** compilado en `--release`, 16 shards, escuchando en `127.0.0.1:6380`.
- **Cliente**: `redis-benchmark` 7.4 (el que trae Redis), ejecutado dentro del contenedor de Redis y
  apuntando a ambos servidores. Mismo proceso, misma CPU, mismas conexiones.
- 100 000 operaciones por prueba, 50 clientes concurrentes.
- **Cliente propio** para el CRUD secuencial: `scripts/benchmark_crud.py`, sin dependencias
  externas, una orden por vuelta (ver la sección siguiente).
- **Cliente propio** para el camino pipelined: `scripts/benchmark_pipelined.py`, sin dependencias
  externas, N órdenes por vuelta y una clave por cliente (ver la sección de H26).
- Máquina: Fedora Linux 45, kernel 7.3, x86_64.

## Resultados

Latencias en milisegundos. `rps` es *requests per second* (más alto es mejor).

| Prueba | rps Redis | rps Ember | Δ | avg Redis | avg Ember | p99 Redis | p99 Ember |
|---|---|---|---|---|---|---|---|
| `SET` | 39 809 | 34 341 | **-13,8 %** | 0,665 | 0,753 | 1,335 | 1,263 |
| `GET` | 41 391 | 34 698 | **-16,2 %** | 0,635 | 0,744 | 1,191 | 1,263 |
| `INCR` | 39 683 | 35 014 | **-11,8 %** | 0,677 | 0,738 | 1,463 | 1,223 |
| `SET` pipelined (10) | 334 448 | 147 710 | **-55,8 %** | 1,128 | 0,766 | 3,255 | 2,319 |
| `GET` pipelined (10) | 398 406 | 156 986 | **-60,6 %** | 0,700 | 0,660 | 1,615 | 1,735 |
| `MSET` (10 claves) | 39 139 | 32 573 | **-16,8 %** | 0,715 | 0,802 | 1,607 | 1,319 |

La fila de `MSET` mide el lote 1 de comandos (H15): es el único test de `redis-benchmark`
que escribe diez claves por comando.

## CRUD secuencial, con cliente propio

`redis-benchmark` mide con 50 clientes y pipelining: es el modo en el que Ember pierde. Con una
orden por vuelta —el modo de un `redis-cli` o de una aplicación— el panorama es otro. El cliente
propio vive en `scripts/benchmark_crud.py`: habla RESP por un socket, sin dependencias.

| Operación | ops/s Ember | ops/s Redis | Delta |
|---|---|---|---|
| `SET` | 10 622 | 10 346 | **+2,7 %** |
| `GET` | 10 939 | 9 919 | **+10,3 %** |
| `DEL` | 10 647 | 9 766 | **+9,0 %** |
| `EXISTS` | 11 296 | 9 978 | **+13,2 %** |

| Operación | avg Ember | avg Redis | p99 Ember | p99 Redis |
|---|---|---|---|---|
| `SET` | 0,093 | 0,096 | 0,185 | 0,204 |
| `GET` | 0,091 | 0,100 | 0,174 | 0,190 |
| `DEL` | 0,093 | 0,101 | 0,181 | 0,202 |
| `EXISTS` | 0,088 | 0,099 | 0,183 | 0,195 |

20 000 iteraciones por operación, latencias en milisegundos. Ember gana en las cuatro: en el camino
de una orden por vuelta el lock por shard se paga una sola vez, y ahí el event loop de `tokio`
con una tarea por conexión no le hace competencia a Redis.

## El camino pipelined (H26)

El hueco de H14 estaba en el pipelining, y la causa no era el store: era el **algoritmo de
Nagle**. Sin `TCP_NODELAY` en las conexiones aceptadas, el servidor espera el ACK diferido del
cliente antes de enviar la respuesta siguiente: con un lote de 50 eso son ~3 ms por lote. H26
mide el camino pipelined con un cliente propio (`scripts/benchmark_pipelined.py`), que escribe
un lote de N órdenes por vuelta y lee las N respuestas, con **una clave por cliente** para no
medir la contención del lock del shard.

Misma máquina, mismos parámetros, mismo cliente contra los dos servidores. La columna
"Ember antes" es la línea base de `develop` (sin `TCP_NODELAY`, sin lote escrito una vez),
medida con el mismo script:

| Escenario | Ember antes | Ember H26 | Redis 7.4 | Δ contra Redis |
|---|---|---|---|---|
| 1 cliente, lote 50, `PING` | 15 018 | **336 885** | 334 838 | **+0,6 %** |
| 1 cliente, lote 50, `SET` | 5 147 | **369 885** | 189 107 | **+95,6 %** |
| 1 cliente, lote 50, `GET` | 6 519 | **184 105** | 175 630 | **+4,8 %** |
| 50 clientes, lote 50, `PING` | 482 739 | **805 802** | 774 232 | **+4,1 %** |
| 50 clientes, lote 50, `SET` | 253 129 | **812 674** | 657 779 | **+23,6 %** |
| 50 clientes, lote 50, `GET` | 279 438 | **545 290** | 534 001 | **+2,1 %** |
| 50 clientes, lote 10, `PING` | 258 558 | 251 488 | 272 882 | **-7,8 %** |
| 50 clientes, lote 10, `SET` | 226 646 | 251 430 | 273 023 | **-7,9 %** |
| 50 clientes, lote 10, `GET` | 189 021 | 229 708 | 234 215 | **-1,9 %** |
| 50 clientes, lote 100, `PING` | — | **982 845** | 971 982 | **+1,1 %** |
| 50 clientes, lote 100, `SET` | — | **992 898** | 824 839 | **+20,4 %** |
| 50 clientes, lote 100, `GET` | — | 581 625 | 591 815 | **-1,7 %** |

Latencias en milisegundos, 50 clientes y lote 50:

| Operación | p50 Ember antes | p50 Ember H26 | p99 Ember antes | p99 Ember H26 |
|---|---|---|---|---|
| `PING` | 0,021 | 0,046 | 0,878 | 0,184 |
| `SET` | 0,008 | 0,046 | 0,846 | 0,171 |
| `GET` | 0,014 | 0,070 | 0,868 | 0,270 |

La lectura:

- El caso de **un cliente** es el que más cambia: 15 k → 337 k ops/s (22×). Con un solo cliente el
  ACK diferido era el techo: la respuesta del lote N no salía hasta que el cliente confirmaba la N-1.
- Con 50 clientes Ember ya **no está detrás** de Redis en el pipelining: gana en `PING` y `SET`
  con lote 50 y con lote 100.
- El **p99** mejora en los tres casos (0,88 ms → 0,18 ms): sin Nagle la cola de latencia se vacía.
- Con **lote 10** Ember queda ~8 % detrás: el lote chico paga el viaje de red por lote y Redis tiene
  menos trabajo por comando.
- El `SET` con un cliente sale un 95 % más rápido que Redis: el camino de escritura de Ember no
  serializa (16 shards, un lock por shard) y el lote se escribe una sola vez.

## Lectura

- En modo secuencial Ember queda **13-16 %** detrás de Redis: el orden de magnitud es el mismo, y la
  diferencia es esperable (Redis atiende un solo hilo; Ember reparte el keyspace en 16 shards con un
  lock por shard, así que cada comando paga un lock que Redis no paga).
- El **p99 de Ember es mejor** que el de Redis en `SET` e `INCR`: la cola de latencia es más
  corta aunque el promedio sea peor.
- El hueco real estaba en el **pipelining**: con 10 comandos por vuelta Redis multiplica por 8-9
  (`SET`: 39 k → 334 k rps) y Ember solo por 4,3 (`SET`: 34 k → 148 k rps). Ahí Ember quedaba
  **2,3 veces más lento**. El techo era el transporte, no el store: Ember pagaba el ACK diferido
  del algoritmo de Nagle. H26 lo cerró (sección anterior).
- El `min` de Ember es más bajo que el de Redis (`SET` pipelined: 0,032 ms contra 0,472 ms):
  cuando la respuesta sale a la primera, Ember no paga la latencia de scheduling de Redis.

## Reproducir

```sh
# Redis de referencia
podman run -d --name redis-bench --network host docker.io/library/redis:7-alpine \
  redis-server --bind 127.0.0.1 --port 6379 --save '' --appendonly no

# Ember
cargo build --release
./target/release/ember --port 6380 --shards 16 &

# Mismo cliente contra los dos
podman exec redis-bench redis-benchmark -h 127.0.0.1 -p 6379 -t set,get,incr -n 100000 -c 50
podman exec redis-bench redis-benchmark -h 127.0.0.1 -p 6380 -t set,get,incr -n 100000 -c 50

# CRUD secuencial con el cliente propio: mismo script contra los dos servidores
python3 scripts/benchmark_crud.py --port 6380 --iterations 20000
python3 scripts/benchmark_crud.py --port 6379 --iterations 20000

# Camino pipelined con el cliente propio: N ordenes por vuelta
python3 scripts/benchmark_pipelined.py --port 6380 --clients 50 --pipeline 50
python3 scripts/benchmark_pipelined.py --port 6379 --clients 50 --pipeline 50
```

## Advertencias

- Los números son de **una** máquina y **una** corrida: sirven para dimensionar, no como
  benchmark publicable.
- Redis corre en un contenedor y Ember como proceso nativo: el overhead del runtime es distinto.
- Ember usa 16 shards y Redis un solo hilo. Con 16 clientes el paralelismo de Ember ni entra en
  juego todavía.
- No se midió con claves persistidas en disco ni con evictions: Redis está en modo volátil.
