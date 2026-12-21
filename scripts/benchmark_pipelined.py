#!/usr/bin/env python3
"""Benchmark del camino pipelined de Ember (o de Redis) con un cliente propio.

Mide el camino de **varios comandos por vuelta**: el cliente escribe un lote de N
comandos en una sola llamada y despues lee las N respuestas. Es el modo en el que
Redis escala linealmente y Ember se aplana, asi que es el que mide el techo del
transporte (H26).

No depende de redis-benchmark ni de redis-cli: habla RESP por un socket TCP, asi que
sirve contra cualquier servidor compatible.

Uso:
    python3 scripts/benchmark_pipelined.py --port 6380
    python3 scripts/benchmark_pipelined.py --port 6379 --clients 50 --pipeline 10

Para comparar, se corre contra los dos servidores con los mismos parametros y la salida
se pega en BENCHMARKS.md.
"""

import argparse
import socket
import statistics
import threading
import time

CRLF = bytes([13, 10])


def frame(*argumentos):
    """Arma el frame RESP de un comando."""
    partes = [b"*" + str(len(argumentos)).encode() + CRLF]
    for argumento in argumentos:
        if isinstance(argumento, str):
            argumento = argumento.encode()
        partes.append(b"$" + str(len(argumento)).encode() + CRLF)
        partes.append(argumento)
        partes.append(CRLF)
    return b"".join(partes)


class Cliente:
    """Cliente RESP minimo: escribe un lote y lee las N respuestas."""

    def __init__(self, host, puerto):
        self.sock = socket.create_connection((host, puerto), timeout=30)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = b""

    def ejecutar_lote(self, lote, respuestas):
        """Escribe un lote de comandos y lee las respuestas."""
        self.sock.sendall(lote)
        for _ in range(respuestas):
            self.leer()

    def leer_linea(self):
        """Lee una linea terminada en CRLF."""
        while True:
            corte = self.buf.find(CRLF)
            if corte >= 0:
                linea = self.buf[:corte]
                self.buf = self.buf[corte + 2:]
                return linea
            trozo = self.sock.recv(65536)
            if not trozo:
                raise ConnectionError("el servidor cerro la conexion")
            self.buf += trozo

    def leer(self):
        """Lee un frame RESP completo y devuelve su payload."""
        cabecera = self.leer_linea()
        tipo = cabecera[:1]
        if tipo in (b"+", b"-", b":"):
            return cabecera[1:]
        if tipo == b"$":
            largo = int(cabecera[1:])
            if largo < 0:
                return None
            while len(self.buf) < largo + 2:
                self.buf += self.sock.recv(65536)
            valor = self.buf[:largo]
            self.buf = self.buf[largo + 2:]
            return valor
        if tipo == b"*":
            largo = int(cabecera[1:])
            if largo < 0:
                return None
            return [self.leer() for _ in range(largo)]
        raise ValueError("prefijo RESP desconocido: " + repr(tipo))

    def cerrar(self):
        """Cierra el socket."""
        self.sock.close()


def percentiles(muestras):
    """Devuelve avg, p50, p95 y p99 en milisegundos."""
    ordenadas = sorted(muestras)

    def pct(fraccion):
        indice = min(len(ordenadas) - 1, int(fraccion * len(ordenadas)))
        return ordenadas[indice]

    return (
        statistics.fmean(muestras),
        pct(0.50),
        pct(0.95),
        pct(0.99),
    )


def medir(host, puerto, clientes, pipeline, iteraciones, comando):
    """Mide el camino pipelined con `clientes` clientes concurrentes."""
    latencias = []
    candado = threading.Lock()

    def worker(indice):
        """Un cliente: escribe lotes de `pipeline` comandos y lee las respuestas."""
        # Cada cliente escribe en **su** clave: con una clave compartida los
        # clientes compiten por el lock del shard y se mediria la contencion del
        # store, no el transporte.
        argumentos = tuple(
            arg.replace("{cliente}", str(indice)) if isinstance(arg, str) else arg
            for arg in comando
        )
        lote = frame(*argumentos) * pipeline
        cliente = Cliente(host, puerto)
        propias = []
        for _ in range(iteraciones + 1):  # el primero es el calentamiento
            marca = time.perf_counter()
            cliente.ejecutar_lote(lote, pipeline)
            if _ > 0:
                propias.append((time.perf_counter() - marca) * 1000)
        cliente.cerrar()
        with candado:
            latencias.extend(propias)

    hilos = [
        threading.Thread(target=worker, args=(indice,)) for indice in range(clientes)
    ]
    inicio = time.perf_counter()
    for hilo in hilos:
        hilo.start()
    for hilo in hilos:
        hilo.join()
    total = time.perf_counter() - inicio

    # La latencia por comando es la del lote dividida por los comandos del lote.
    por_comando = [latencia / pipeline for latencia in latencias]
    avg, p50, p95, p99 = percentiles(por_comando)
    operaciones = clientes * iteraciones * pipeline
    return (
        operaciones / total,
        avg,
        p50,
        p95,
        p99,
        statistics.fmean(latencias),
    )


def main():
    parser = argparse.ArgumentParser(description="Benchmark del camino pipelined de Ember.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6380)
    parser.add_argument("--clients", type=int, default=50)
    parser.add_argument("--pipeline", type=int, default=10)
    parser.add_argument("--iterations", type=int, default=200)
    parser.add_argument("--warmup", type=int, default=1000)
    args = parser.parse_args()

    operaciones = [
        ("PING", ("PING",)),
        ("SET", ("SET", "bench:key:{cliente}", "valor")),
        ("GET", ("GET", "bench:key:{cliente}")),
    ]

    # Calentamiento: abre las conexiones y deja el servidor listo.
    for _ in range(args.warmup):
        cliente = Cliente(args.host, args.port)
        cliente.ejecutar_lote(frame("PING"), 1)
        cliente.cerrar()

    print(
        "servidor {}:{}  clientes {}  lote {}  iteraciones {}".format(
            args.host, args.port, args.clients, args.pipeline, args.iterations
        )
    )
    print()
    print(
        "| Operacion | ops/s | lat por op (ms) | p50 (ms) | p95 (ms) | p99 (ms) | lat por lote (ms) |"
    )
    print("|---|---|---|---|---|---|---|")
    for nombre, comando in operaciones:
        ops, avg, p50, p95, p99, lat_lote = medir(
            args.host, args.port, args.clients, args.pipeline, args.iterations, comando
        )
        print(
            "| {} | {:.0f} | {:.3f} | {:.3f} | {:.3f} | {:.3f} | {:.3f} |".format(
                nombre, ops, avg, p50, p95, p99, lat_lote
            )
        )
    print()


if __name__ == "__main__":
    main()
