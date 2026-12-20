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

## Lectura

- En modo secuencial Ember queda **13-16 %** detrás de Redis: el orden de magnitud es el mismo, y la
  diferencia es esperable (Redis atiende un solo hilo; Ember reparte el keyspace en 16 shards con un
  lock por shard, así que cada comando paga un lock que Redis no paga).
- El **p99 de Ember es mejor** que el de Redis en `SET` e `INCR`: la cola de latencia es más
  corta aunque el promedio sea peor.
- El hueco real está en el **pipelining**: con 10 comandos por vuelta Redis multiplica por 8-9
  (`SET`: 39 k → 334 k rps) y Ember solo por 4,3 (`SET`: 34 k → 148 k rps). Ahí Ember queda
  **2,3 veces más lento**. Es el punto donde hay trabajo: el camino pipelined de Ember paga un
  `flush` por lote y un `select!` por lectura, mientras Redis acumula y escribe una sola vez.
  Queda anotado como historia (`H26` en el tablero de pendientes).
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
```

## Advertencias

- Los números son de **una** máquina y **una** corrida: sirven para dimensionar, no como
  benchmark publicable.
- Redis corre en un contenedor y Ember como proceso nativo: el overhead del runtime es distinto.
- Ember usa 16 shards y Redis un solo hilo. Con 16 clientes el paralelismo de Ember ni entra en
  juego todavía.
- No se midió con claves persistidas en disco ni con evictions: Redis está en modo volátil.
