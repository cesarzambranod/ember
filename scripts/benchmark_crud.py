#!/usr/bin/env python3
"""Benchmark CRUD secuencial de Ember (o de Redis) con un cliente propio.

Mide el camino de una orden por vuelta: SET, GET, DEL y EXISTS, con la
latencia de cada una. No depende de redis-benchmark ni de redis-cli: habla
RESP por un socket TCP, así que sirve contra cualquier servidor compatible.

Uso:
    python3 scripts/benchmark_crud.py --port 6380
    python3 scripts/benchmark_crud.py --port 6379 --iterations 20000

Para comparar, se corre contra los dos servidores con los mismos parámetros
y la salida se pega en BENCHMARKS.md.
"""

import argparse
import socket
import statistics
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
    """Cliente RESP mínimo: escribe un frame y lee la respuesta completa."""

    def __init__(self, host, puerto):
        self.sock = socket.create_connection((host, puerto), timeout=10)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = b""

    def ejecutar(self, *argumentos):
        """Ejecuta un comando y devuelve su respuesta."""
        self.sock.sendall(frame(*argumentos))
        return self.leer()

    def leer_linea(self):
        """Lee una línea terminada en CRLF."""
        while True:
            corte = self.buf.find(CRLF)
            if corte >= 0:
                linea = self.buf[:corte]
                self.buf = self.buf[corte + 2:]
                return linea
            trozo = self.sock.recv(65536)
            if not trozo:
                raise ConnectionError("el servidor cerró la conexión")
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


def main():
    parser = argparse.ArgumentParser(description="Benchmark CRUD secuencial de Ember.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6380)
    parser.add_argument("--iterations", type=int, default=20000)
    parser.add_argument("--warmup", type=int, default=1000)
    args = parser.parse_args()

    cliente = Cliente(args.host, args.port)
    operaciones = [
        ("SET", ("SET", "bench:key", "valor")),
        ("GET", ("GET", "bench:key")),
        ("DEL", ("DEL", "bench:key")),
        ("EXISTS", ("EXISTS", "bench:key")),
    ]

    for _ in range(args.warmup):
        cliente.ejecutar("PING")

    print("servidor {}:{}  iteraciones {}".format(args.host, args.port, args.iterations))
    print()
    print("| Operación | ops/s | avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) |")
    print("|---|---|---|---|---|---|")
    for nombre, comando in operaciones:
        latencias = []
        inicio = time.perf_counter()
        for _ in range(args.iterations):
            marca = time.perf_counter()
            cliente.ejecutar(*comando)
            latencias.append((time.perf_counter() - marca) * 1000)
        total = time.perf_counter() - inicio
        avg, p50, p95, p99 = percentiles(latencias)
        print(
            "| {} | {:.0f} | {:.3f} | {:.3f} | {:.3f} | {:.3f} |".format(
                nombre, args.iterations / total, avg, p50, p95, p99
            )
        )
    print()
    cliente.cerrar()


if __name__ == "__main__":
    main()
