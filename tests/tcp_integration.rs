//! Integración sobre TCP real: la semántica de los 10 comandos.
//!
//! El servidor escucha en un puerto efímero de 127.0.0.1 (RNF-03.2) y el
//! cliente habla RESP como lo haría $redis-cli$ (RNF-04.1).

mod support;

use std::net::SocketAddr;

use bytes::BytesMut;
use support::{fin_de_frame, respuesta, spawn_test_listener, TIMEOUT};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Cliente TCP mínimo: escribe frames RESP y lee respuestas completas.
struct Cliente {
    stream: TcpStream,
    buf: BytesMut,
}

impl Cliente {
    /// Conecta con el servidor.
    async fn conectar(direccion: SocketAddr) -> Cliente {
        let stream = TcpStream::connect(direccion).await.unwrap();
        Cliente {
            stream,
            buf: BytesMut::new(),
        }
    }

    /// Envía un comando y devuelve el frame de respuesta completo.
    async fn ejecutar(&mut self, argumentos: &[&str]) -> Vec<u8> {
        let frame = support::comando_frame(argumentos);
        self.enviar(&frame).await
    }

    /// Envía bytes crudos y devuelve el frame de respuesta completo.
    async fn enviar(&mut self, datos: &[u8]) -> Vec<u8> {
        self.stream.write_all(datos).await.unwrap();
        self.stream.flush().await.unwrap();
        self.leer_frame().await
    }

    /// Lee un frame RESP completo del socket.
    async fn leer_frame(&mut self) -> Vec<u8> {
        loop {
            if let Some(fin) = fin_de_frame(&self.buf[..]) {
                return self.buf.split_to(fin).to_vec();
            }
            let leidos = tokio::time::timeout(TIMEOUT, self.stream.read_buf(&mut self.buf))
                .await
                .expect("el servidor no respondió a tiempo")
                .unwrap();
            assert!(leidos > 0, "el servidor cerró la conexión antes de tiempo");
        }
    }
}

/// El entero de una respuesta de tipo integer, sin el prefijo ':'.
fn entero(respuesta: &[u8]) -> i64 {
    String::from_utf8_lossy(respuesta)
        .trim()
        .trim_start_matches(':')
        .parse()
        .expect("respuesta no numérica")
}

/// Levanta un servidor real y devuelve la dirección.
async fn servidor() -> (SocketAddr, tokio_util::sync::CancellationToken) {
    let (direccion, token, _tarea) = spawn_test_listener(4).await;
    (direccion, token)
}

// ------------------------------------------------------ T7.2 ciclo completo

#[tokio::test]
async fn el_ciclo_completo_sobre_tcp() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    // SET crea la clave.
    assert_eq!(
        cliente.ejecutar(&["SET", "k", "v"]).await,
        b"+OK\r\n".to_vec()
    );
    // GET devuelve el valor.
    assert_eq!(
        cliente.ejecutar(&["GET", "k"]).await,
        b"$1\r\nv\r\n".to_vec()
    );
    // Sin TTL: -1 (RNF-04.2).
    assert_eq!(cliente.ejecutar(&["TTL", "k"]).await, b":-1\r\n".to_vec());
    assert_eq!(cliente.ejecutar(&["PTTL", "k"]).await, b":-1\r\n".to_vec());
    // EXPIRE aplica el TTL.
    assert_eq!(
        cliente.ejecutar(&["EXPIRE", "k", "30"]).await,
        b":1\r\n".to_vec()
    );
    let ttl = entero(&cliente.ejecutar(&["TTL", "k"]).await);
    assert!((29..=30).contains(&ttl), "ttl inesperado: {ttl}");
    // EXISTS cuenta la clave.
    assert_eq!(cliente.ejecutar(&["EXISTS", "k"]).await, b":1\r\n".to_vec());
    // DEL la elimina.
    assert_eq!(cliente.ejecutar(&["DEL", "k"]).await, b":1\r\n".to_vec());
    assert_eq!(cliente.ejecutar(&["EXISTS", "k"]).await, b":0\r\n".to_vec());
    // Y GET devuelve bulk nil.
    assert_eq!(cliente.ejecutar(&["GET", "k"]).await, b"$-1\r\n".to_vec());

    token.cancel();
}

#[tokio::test]
async fn los_contadores_incr_y_decr() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    assert_eq!(cliente.ejecutar(&["INCR", "c"]).await, b":1\r\n".to_vec());
    assert_eq!(cliente.ejecutar(&["INCR", "c"]).await, b":2\r\n".to_vec());
    assert_eq!(cliente.ejecutar(&["DECR", "c"]).await, b":1\r\n".to_vec());
    assert_eq!(cliente.ejecutar(&["DECR", "c"]).await, b":0\r\n".to_vec());

    token.cancel();
}

#[tokio::test]
async fn set_con_ex_y_con_px_fijan_el_ttl() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    // EX cuenta segundos.
    assert_eq!(
        cliente.ejecutar(&["SET", "e", "v", "EX", "60"]).await,
        b"+OK\r\n".to_vec()
    );
    let ttl = entero(&cliente.ejecutar(&["TTL", "e"]).await);
    assert!((59..=60).contains(&ttl), "ttl inesperado: {ttl}");

    // PX cuenta milisegundos.
    assert_eq!(
        cliente.ejecutar(&["SET", "p", "v", "PX", "60000"]).await,
        b"+OK\r\n".to_vec()
    );
    let ttl = entero(&cliente.ejecutar(&["TTL", "p"]).await);
    assert!((59..=60).contains(&ttl), "ttl inesperado: {ttl}");

    // El PTTL está dentro del rango esperado.
    let pttl = entero(&cliente.ejecutar(&["PTTL", "p"]).await);
    assert!(pttl > 0 && pttl <= 60_000, "pttl inesperado: {pttl}");

    // SET sin opciones quita el TTL previo (RF-02.8).
    assert_eq!(
        cliente.ejecutar(&["SET", "e", "v"]).await,
        b"+OK\r\n".to_vec()
    );
    assert_eq!(cliente.ejecutar(&["TTL", "e"]).await, b":-1\r\n".to_vec());

    token.cancel();
}

#[tokio::test]
async fn un_valor_no_entero_produce_el_error_de_redis() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    cliente.ejecutar(&["SET", "k", "abc"]).await;
    assert_eq!(
        cliente.ejecutar(&["INCR", "k"]).await,
        b"-ERR value is not an integer or out of range\r\n".to_vec()
    );
    // La clave queda intacta (RF-02.17).
    assert_eq!(
        cliente.ejecutar(&["GET", "k"]).await,
        b"$3\r\nabc\r\n".to_vec()
    );

    token.cancel();
}

#[tokio::test]
async fn ping_con_y_sin_mensaje() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    assert_eq!(cliente.ejecutar(&["PING"]).await, b"+PONG\r\n".to_vec());
    assert_eq!(
        cliente.ejecutar(&["PING", "hola"]).await,
        b"$4\r\nhola\r\n".to_vec()
    );

    token.cancel();
}

#[tokio::test]
async fn los_valores_son_binarios() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    // Un payload que no es UTF-8 (RF-01.9).
    let mut frame = b"*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$3\r\n".to_vec();
    frame.extend_from_slice(&[0x00, 0xff, 0xfe]);
    frame.extend_from_slice(b"\r\n");
    assert_eq!(cliente.enviar(&frame).await, b"+OK\r\n".to_vec());

    // GET devuelve el payload byte a byte.
    assert_eq!(
        cliente.ejecutar(&["GET", "b"]).await,
        b"$3\r\n\x00\xff\xfe\r\n".to_vec()
    );

    token.cancel();
}

#[tokio::test]
async fn los_sentinelas_y_las_claves_multiples() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    // Una clave inexistente: -2 (RNF-04.2).
    assert_eq!(
        cliente.ejecutar(&["TTL", "no-existe"]).await,
        b":-2\r\n".to_vec()
    );
    assert_eq!(
        cliente.ejecutar(&["PTTL", "no-existe"]).await,
        b":-2\r\n".to_vec()
    );

    // DEL y EXISTS aceptan varias claves.
    cliente.ejecutar(&["SET", "a", "1"]).await;
    cliente.ejecutar(&["SET", "b", "2"]).await;
    assert_eq!(
        cliente.ejecutar(&["DEL", "a", "b"]).await,
        b":2\r\n".to_vec()
    );
    assert_eq!(
        cliente.ejecutar(&["EXISTS", "a", "b"]).await,
        b":0\r\n".to_vec()
    );

    token.cancel();
}

#[tokio::test]
async fn un_error_de_arity_no_cierra_la_conexion() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    let respuesta = cliente.ejecutar(&["GET"]).await;
    assert_eq!(
        respuesta,
        b"-ERR wrong number of arguments for 'GET' command\r\n".to_vec()
    );
    // La conexión sigue viva (RF-01.6).
    assert_eq!(cliente.ejecutar(&["PING"]).await, b"+PONG\r\n".to_vec());

    token.cancel();
}

#[tokio::test]
async fn un_error_de_protocolo_cierra_la_conexion() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    // Un array RESP malformado sigue siendo un error de protocolo: el
    // prefijo desconocido ya no lo es, porque es una orden inline (RF-01.4).
    let respuesta = cliente.enviar(b"*1\r\n$abc\r\n").await;
    assert!(
        respuesta.starts_with(b"-ERR protocol error:"),
        "respuesta inesperada: {respuesta:?}"
    );

    // Y la conexión se cierra de forma ordenada (RF-01.12).
    let mut buf = [0u8; 1];
    let leidos = tokio::time::timeout(TIMEOUT, cliente.stream.read(&mut buf))
        .await
        .expect("el servidor no cerró la conexión")
        .unwrap();
    assert_eq!(leidos, 0, "la conexión debería haberse cerrado");

    token.cancel();
}

#[tokio::test]
async fn los_comandos_del_lote_uno_funcionan_sobre_tcp() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    // SET con NX responde con el entero, no con +OK.
    assert_eq!(
        cliente.ejecutar(&["SET", "k", "v", "NX"]).await,
        respuesta("+OK~")
    );
    // La segunda escritura no cambia el valor.
    assert_eq!(
        cliente.ejecutar(&["SET", "k", "v2", "NX"]).await,
        respuesta("$-1~")
    );
    assert_eq!(cliente.ejecutar(&["GET", "k"]).await, respuesta("$1~v~"));

    // PERSIST saca el TTL de la clave.
    cliente.ejecutar(&["SET", "t", "v", "EX", "60"]).await;
    assert_eq!(cliente.ejecutar(&["PERSIST", "t"]).await, respuesta(":1~"));
    assert_eq!(cliente.ejecutar(&["TTL", "t"]).await, respuesta(":-1~"));

    // TYPE devuelve el tipo del valor.
    assert_eq!(
        cliente.ejecutar(&["TYPE", "k"]).await,
        respuesta("+string~")
    );
    assert_eq!(
        cliente.ejecutar(&["TYPE", "no-existe"]).await,
        respuesta("+none~")
    );

    // INCRBY y DECRBY mueven el contador.
    assert_eq!(
        cliente.ejecutar(&["INCRBY", "c", "5"]).await,
        respuesta(":5~")
    );
    assert_eq!(
        cliente.ejecutar(&["DECRBY", "c", "2"]).await,
        respuesta(":3~")
    );

    // MSET escribe varias claves y MGET las devuelve en orden.
    assert_eq!(
        cliente.ejecutar(&["MSET", "a", "1", "b", "2"]).await,
        respuesta("+OK~")
    );
    assert_eq!(
        cliente.ejecutar(&["MGET", "a", "b", "no-existe"]).await,
        respuesta("*3~$1~1~$1~2~$-1~")
    );

    // DBSIZE cuenta las claves del keyspace.
    assert_eq!(cliente.ejecutar(&["DBSIZE"]).await, respuesta(":5~"));
    // FLUSHDB las borra.
    assert_eq!(cliente.ejecutar(&["FLUSHDB"]).await, respuesta("+OK~"));
    assert_eq!(cliente.ejecutar(&["DBSIZE"]).await, respuesta(":0~"));

    token.cancel();
}

// --------------------------------------------- T12.7 iteración del keyspace

/// Lee una cabecera numérica de un frame RESP (`$3` o `*2`).
///
/// Devuelve el número y la posición justo después del CRLF.
fn leer_cabecera(frame: &[u8], prefijo: usize) -> (i64, usize) {
    let mut pos = prefijo + 1;
    while frame[pos] != b'\r' {
        pos += 1;
    }
    let numero = std::str::from_utf8(&frame[prefijo + 1..pos])
        .expect("cabecera no numerica")
        .parse()
        .expect("cabecera no numerica");
    (numero, pos + 2)
}

/// Interpreta un array RESP de bulk strings.
fn array_de_bulk(frame: &[u8]) -> Vec<String> {
    let mut pos = 0usize;
    assert_eq!(frame[pos], b'*');
    let (cuantos, fin) = leer_cabecera(frame, 0);
    pos = fin;
    let mut elementos = Vec::new();
    for _ in 0..cuantos {
        assert_eq!(frame[pos], b'$');
        let (largo, fin) = leer_cabecera(frame, pos);
        let largo = usize::try_from(largo).expect("largo negativo");
        elementos.push(String::from_utf8_lossy(&frame[fin..fin + largo]).into_owned());
        pos = fin + largo + 2;
    }
    elementos
}

/// Interpreta la respuesta de `SCAN`: el cursor y las claves del lote.
fn respuesta_scan(frame: &[u8]) -> (String, Vec<String>) {
    let mut pos = 0usize;
    assert_eq!(frame[pos], b'*');
    let (elementos, fin) = leer_cabecera(frame, 0);
    assert_eq!(elementos, 2);
    pos = fin;

    assert_eq!(frame[pos], b'$');
    let (largo, fin) = leer_cabecera(frame, pos);
    let largo = usize::try_from(largo).expect("largo negativo");
    let cursor = String::from_utf8_lossy(&frame[fin..fin + largo]).into_owned();
    pos = fin + largo + 2;

    assert_eq!(frame[pos], b'*');
    let (cuantos, fin) = leer_cabecera(frame, pos);
    pos = fin;
    let mut claves = Vec::new();
    for _ in 0..cuantos {
        assert_eq!(frame[pos], b'$');
        let (largo, fin) = leer_cabecera(frame, pos);
        let largo = usize::try_from(largo).expect("largo negativo");
        claves.push(String::from_utf8_lossy(&frame[fin..fin + largo]).into_owned());
        pos = fin + largo + 2;
    }
    (cursor, claves)
}

#[tokio::test]
async fn la_iteracion_con_scan_cubre_el_keyspace() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    for indice in 0..12 {
        let clave = format!("clave{indice:02}");
        cliente.ejecutar(&["SET", &clave, "v"]).await;
    }

    let mut vistas: Vec<String> = Vec::new();
    let mut cursor = String::from("0");
    for _ in 0..20 {
        let frame = cliente.ejecutar(&["SCAN", &cursor, "COUNT", "5"]).await;
        let (siguiente, lote) = respuesta_scan(&frame);
        vistas.extend(lote);
        cursor = siguiente;
        if cursor == "0" {
            break;
        }
    }

    assert_eq!(cursor, "0", "la iteración tiene que terminar");
    vistas.sort();
    vistas.dedup();
    assert_eq!(vistas.len(), 12);

    token.cancel();
}

#[tokio::test]
async fn scan_con_patron_filtra_el_lote() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;
    cliente.ejecutar(&["SET", "a:1", "v"]).await;
    cliente.ejecutar(&["SET", "a:2", "v"]).await;
    cliente.ejecutar(&["SET", "b:1", "v"]).await;

    let frame = cliente.ejecutar(&["SCAN", "0", "MATCH", "a:*"]).await;
    let (cursor, claves) = respuesta_scan(&frame);
    assert_eq!(cursor, "0");
    let mut claves = claves;
    claves.sort();
    assert_eq!(claves, vec!["a:1", "a:2"]);

    token.cancel();
}

#[tokio::test]
async fn keys_devuelve_las_claves_que_casan() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;
    cliente.ejecutar(&["SET", "a:1", "v"]).await;
    cliente.ejecutar(&["SET", "a:2", "v"]).await;
    cliente.ejecutar(&["SET", "b:1", "v"]).await;

    let frame = cliente.ejecutar(&["KEYS", "a:*"]).await;
    assert_eq!(array_de_bulk(&frame), vec!["a:1", "a:2"]);

    token.cancel();
}

#[tokio::test]
async fn randomkey_devuelve_una_clave_del_keyspace() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    // Sin claves, la respuesta es bulk nil.
    assert_eq!(cliente.ejecutar(&["RANDOMKEY"]).await, respuesta("$-1~"));

    cliente.ejecutar(&["SET", "k", "v"]).await;
    assert_eq!(cliente.ejecutar(&["RANDOMKEY"]).await, respuesta("$1~k~"));

    token.cancel();
}

#[tokio::test]
async fn el_cursor_invalido_se_responde_con_el_error_de_redis() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    assert_eq!(
        cliente.ejecutar(&["SCAN", "abc"]).await,
        respuesta("-ERR invalid cursor~")
    );

    token.cancel();
}

#[tokio::test]
async fn una_orden_inline_se_atiende_como_un_array_resp() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    // Una linea de texto plano es una orden: la respuesta es la misma.
    assert_eq!(cliente.enviar(b"PING\r\n").await, respuesta("+PONG~"));

    // Con argumentos y con el terminador de linea sin CR.
    assert_eq!(
        cliente.enviar(b"SET clave valor\n").await,
        respuesta("+OK~")
    );
    assert_eq!(
        cliente.ejecutar(&["GET", "clave"]).await,
        respuesta("$5~valor~")
    );

    token.cancel();
}

#[tokio::test]
async fn una_linea_inline_en_blanco_se_ignora() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    // La linea en blanco no produce respuesta: la unica que llega es la del PING.
    assert_eq!(cliente.enviar(b"\r\nPING\r\n").await, respuesta("+PONG~"));

    token.cancel();
}

#[tokio::test]
async fn los_strings_avanzados_funcionan_sobre_tcp() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    // APPEND crea la clave y devuelve la longitud.
    assert_eq!(
        cliente.ejecutar(&["APPEND", "k", "hola"]).await,
        respuesta(":4~")
    );
    assert_eq!(
        cliente.ejecutar(&["APPEND", "k", " mundo"]).await,
        respuesta(":10~")
    );
    assert_eq!(
        cliente.ejecutar(&["GET", "k"]).await,
        respuesta("$10~hola mundo~")
    );
    // STRLEN mide el valor.
    assert_eq!(cliente.ejecutar(&["STRLEN", "k"]).await, respuesta(":10~"));
    // GETRANGE recorta y acepta indices negativos.
    assert_eq!(
        cliente.ejecutar(&["GETRANGE", "k", "0", "3"]).await,
        respuesta("$4~hola~")
    );
    assert_eq!(
        cliente.ejecutar(&["GETRANGE", "k", "-5", "-1"]).await,
        respuesta("$5~mundo~")
    );
    // SETRANGE devuelve la longitud resultante.
    assert_eq!(
        cliente.ejecutar(&["SETRANGE", "s", "2", "ab"]).await,
        respuesta(":4~")
    );
    // GETSET devuelve el valor anterior.
    assert_eq!(
        cliente.ejecutar(&["GETSET", "k", "nuevo"]).await,
        respuesta("$10~hola mundo~")
    );
    // GETDEL devuelve el valor y borra la clave.
    assert_eq!(
        cliente.ejecutar(&["GETDEL", "k"]).await,
        respuesta("$5~nuevo~")
    );
    assert_eq!(cliente.ejecutar(&["EXISTS", "k"]).await, respuesta(":0~"));
    // GETEX devuelve el valor y fija el TTL.
    cliente.ejecutar(&["SET", "g", "v"]).await;
    assert_eq!(
        cliente.ejecutar(&["GETEX", "g", "EX", "60"]).await,
        respuesta("$1~v~")
    );
    assert_eq!(cliente.ejecutar(&["TTL", "g"]).await, respuesta(":60~"));

    token.cancel();
}

#[tokio::test]
async fn copy_y_rename_funcionan_sobre_tcp() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    cliente.ejecutar(&["SET", "o", "v"]).await;
    // COPY copia el valor.
    assert_eq!(
        cliente.ejecutar(&["COPY", "o", "d"]).await,
        respuesta(":1~")
    );
    assert_eq!(cliente.ejecutar(&["GET", "d"]).await, respuesta("$1~v~"));
    // Sin REPLACE, un destino existente no se sobrecribe.
    cliente.ejecutar(&["SET", "d", "w"]).await;
    assert_eq!(
        cliente.ejecutar(&["COPY", "o", "d"]).await,
        respuesta(":0~")
    );
    assert_eq!(cliente.ejecutar(&["GET", "d"]).await, respuesta("$1~w~"));
    // RENAME traslada el valor y borra el origen.
    assert_eq!(
        cliente.ejecutar(&["RENAME", "o", "r"]).await,
        respuesta("+OK~")
    );
    assert_eq!(cliente.ejecutar(&["EXISTS", "o"]).await, respuesta(":0~"));
    assert_eq!(cliente.ejecutar(&["GET", "r"]).await, respuesta("$1~v~"));
    // RENAMENX no renombra si el destino existe.
    assert_eq!(
        cliente.ejecutar(&["RENAMENX", "r", "d"]).await,
        respuesta(":0~")
    );
    assert_eq!(cliente.ejecutar(&["EXISTS", "r"]).await, respuesta(":1~"));

    token.cancel();
}

#[tokio::test]
async fn el_ttl_absoluto_funciona_sobre_tcp() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    let ahora = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let expiracion = ahora + 60;

    cliente.ejecutar(&["SET", "k", "v"]).await;
    let marca = expiracion.to_string();
    assert_eq!(
        cliente.ejecutar(&["EXPIREAT", "k", marca.as_str()]).await,
        respuesta(":1~")
    );
    let devuelta = entero(&cliente.ejecutar(&["EXPIRETIME", "k"]).await);
    assert!(
        (expiracion as i64 - 1..=expiracion as i64 + 1).contains(&devuelta),
        "expiracion inesperada: {devuelta}"
    );
    // PEXPIREAT trabaja en milisegundos.
    let en_ms = (expiracion + 60) * 1000;
    let marca_ms = en_ms.to_string();
    assert_eq!(
        cliente
            .ejecutar(&["PEXPIREAT", "k", marca_ms.as_str()])
            .await,
        respuesta(":1~")
    );
    let devuelta_ms = entero(&cliente.ejecutar(&["PEXPIRETIME", "k"]).await);
    assert!(
        (en_ms as i64 - 1..=en_ms as i64 + 1).contains(&devuelta_ms),
        "expiracion inesperada: {devuelta_ms}"
    );
    // PEXPIRE es relativo y en milisegundos.
    assert_eq!(
        cliente.ejecutar(&["PEXPIRE", "k", "60000"]).await,
        respuesta(":1~")
    );
    assert_eq!(cliente.ejecutar(&["TTL", "k"]).await, respuesta(":60~"));

    token.cancel();
}

#[tokio::test]
async fn los_errores_de_los_comandos_nuevos_no_cierran_la_conexion() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    assert_eq!(
        cliente.ejecutar(&["SETRANGE", "k", "-1", "ab"]).await,
        respuesta("-ERR offset is out of range~")
    );
    assert_eq!(
        cliente.ejecutar(&["RENAME", "nope", "d"]).await,
        respuesta("-ERR no such key~")
    );
    assert_eq!(
        cliente
            .ejecutar(&["GETEX", "k", "EX", "10", "PX", "1000"])
            .await,
        respuesta("-ERR syntax error~")
    );
    // La conexion sigue viva.
    assert_eq!(cliente.ejecutar(&["PING"]).await, respuesta("+PONG~"));

    token.cancel();
}

// ------------------------------------------------------- H18: los hashes

#[tokio::test]
async fn el_ciclo_de_un_hash_sobre_tcp() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    // HSET crea el hash y devuelve la cantidad de campos nuevos.
    assert_eq!(
        cliente
            .ejecutar(&["HSET", "h", "f1", "v1", "f2", "v2"])
            .await,
        respuesta(":2~")
    );
    // Sobrescribir un campo que ya existe no cuenta como campo nuevo.
    assert_eq!(
        cliente.ejecutar(&["HSET", "h", "f1", "otro"]).await,
        respuesta(":0~")
    );

    // HGET lee un campo; un campo que no existe es nil.
    assert_eq!(
        cliente.ejecutar(&["HGET", "h", "f1"]).await,
        respuesta("$4~otro~")
    );
    assert_eq!(
        cliente.ejecutar(&["HGET", "h", "no"]).await,
        respuesta("$-1~")
    );

    // HMGET devuelve los campos en el orden pedido.
    assert_eq!(
        cliente.ejecutar(&["HMGET", "h", "f2", "no"]).await,
        respuesta("*2~$2~v2~$-1~")
    );

    // HLEN, HEXISTS y HSTRLEN.
    assert_eq!(cliente.ejecutar(&["HLEN", "h"]).await, respuesta(":2~"));
    assert_eq!(
        cliente.ejecutar(&["HEXISTS", "h", "f1"]).await,
        respuesta(":1~")
    );
    assert_eq!(
        cliente.ejecutar(&["HSTRLEN", "h", "f1"]).await,
        respuesta(":4~")
    );

    // HKEYS, HVALS y HGETALL devuelven los campos ordenados.
    assert_eq!(
        cliente.ejecutar(&["HKEYS", "h"]).await,
        respuesta("*2~$2~f1~$2~f2~")
    );
    assert_eq!(
        cliente.ejecutar(&["HVALS", "h"]).await,
        respuesta("*2~$4~otro~$2~v2~")
    );
    assert_eq!(
        cliente.ejecutar(&["HGETALL", "h"]).await,
        respuesta("*4~$2~f1~$4~otro~$2~f2~$2~v2~")
    );

    // HMSET responde OK y HSETNX no pisa un campo que ya existe.
    assert_eq!(
        cliente.ejecutar(&["HMSET", "h2", "a", "1"]).await,
        respuesta("+OK~")
    );
    assert_eq!(
        cliente.ejecutar(&["HSETNX", "h2", "a", "2"]).await,
        respuesta(":0~")
    );

    // HINCRBY mueve el contador del campo.
    assert_eq!(
        cliente.ejecutar(&["HINCRBY", "h2", "n", "5"]).await,
        respuesta(":5~")
    );
    assert_eq!(
        cliente.ejecutar(&["HINCRBY", "h2", "n", "-2"]).await,
        respuesta(":3~")
    );

    // HDEL borra campos; con el ultimo, la clave se va del keyspace.
    assert_eq!(
        cliente.ejecutar(&["HDEL", "h", "f1"]).await,
        respuesta(":1~")
    );
    assert_eq!(cliente.ejecutar(&["EXISTS", "h"]).await, respuesta(":1~"));
    assert_eq!(
        cliente.ejecutar(&["HDEL", "h", "f2"]).await,
        respuesta(":1~")
    );
    assert_eq!(cliente.ejecutar(&["EXISTS", "h"]).await, respuesta(":0~"));

    token.cancel();
}

#[tokio::test]
async fn el_wrongtype_llega_al_cliente_sobre_tcp() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    cliente.ejecutar(&["HSET", "h", "f1", "v1"]).await;
    assert_eq!(
        cliente.ejecutar(&["GET", "h"]).await,
        respuesta("-WRONGTYPE Operation against a key holding the wrong kind of value~")
    );
    assert_eq!(
        cliente.ejecutar(&["APPEND", "h", "x"]).await,
        respuesta("-WRONGTYPE Operation against a key holding the wrong kind of value~")
    );
    // La conexion sigue viva.
    assert_eq!(cliente.ejecutar(&["PING"]).await, respuesta("+PONG~"));

    token.cancel();
}

#[tokio::test]
async fn el_hash_participa_del_keyspace_sobre_tcp() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    cliente.ejecutar(&["HSET", "h", "f1", "v1"]).await;
    assert_eq!(cliente.ejecutar(&["EXISTS", "h"]).await, respuesta(":1~"));
    assert_eq!(cliente.ejecutar(&["TYPE", "h"]).await, respuesta("+hash~"));
    assert_eq!(cliente.ejecutar(&["DBSIZE"]).await, respuesta(":1~"));
    assert_eq!(
        cliente.ejecutar(&["KEYS", "*"]).await,
        respuesta("*1~$1~h~")
    );
    // El TTL de un hash es el de su clave.
    assert_eq!(
        cliente.ejecutar(&["EXPIRE", "h", "60"]).await,
        respuesta(":1~")
    );
    assert_eq!(cliente.ejecutar(&["TTL", "h"]).await, respuesta(":60~"));
    // DEL se lleva la clave entera, con todos sus campos.
    assert_eq!(cliente.ejecutar(&["DEL", "h"]).await, respuesta(":1~"));
    assert_eq!(cliente.ejecutar(&["DBSIZE"]).await, respuesta(":0~"));

    token.cancel();
}

#[tokio::test]
async fn hscan_recorre_los_campos_sobre_tcp() {
    let (direccion, token) = servidor().await;
    let mut cliente = Cliente::conectar(direccion).await;

    cliente
        .ejecutar(&["HSET", "h", "a", "1", "b", "2", "c", "3"])
        .await;
    // COUNT 2 devuelve dos campos y deja el cursor en la posicion siguiente.
    assert_eq!(
        cliente.ejecutar(&["HSCAN", "h", "0", "COUNT", "2"]).await,
        respuesta("*2~$1~2~*4~$1~a~$1~1~$1~b~$1~2~")
    );
    // El cursor reanuda donde quedo.
    assert_eq!(
        cliente.ejecutar(&["HSCAN", "h", "2", "COUNT", "2"]).await,
        respuesta("*2~$1~0~*2~$1~c~$1~3~")
    );
    // MATCH filtra los campos.
    assert_eq!(
        cliente.ejecutar(&["HSCAN", "h", "0", "MATCH", "a"]).await,
        respuesta("*2~$1~0~*2~$1~a~$1~1~")
    );

    token.cancel();
}
