# Imagen oficial de Ember: build en una etapa y runtime minimo en otra.
#
# Dentro de un contenedor el loopback no es alcanzable desde el host, asi que
# la imagen arranca con --bind 0.0.0.0. Sin AUTH ni cifrado (L-7): la imagen
# no se debe publicar en una red sin firewall.

FROM rust:1-bookworm AS build

WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked --bin ember

FROM debian:bookworm-slim

# El servidor corre como usuario sin privilegios.
RUN useradd --system --user-group --uid 10001 --create-home ember

COPY --from=build /build/target/release/ember /usr/local/bin/ember

USER ember
EXPOSE 6379
ENTRYPOINT ["/usr/local/bin/ember"]
CMD ["--bind", "0.0.0.0", "--port", "6379", "--shards", "16"]
