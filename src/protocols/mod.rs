use crate::{cli::Protocol, config::Config};
use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use futures_util::{stream::SplitSink, SinkExt, StreamExt};
use rand::Rng;
use std::{sync::Arc, time::Duration};
use tokio::{
    net::TcpStream,
    sync::{mpsc, Mutex},
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Message},
    MaybeTlsStream, WebSocketStream,
};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub struct Reply {
    pub tx: u64,
    pub rx: u64,
    pub response: Option<String>,
}

#[async_trait]
pub trait LoadTarget: Send {
    async fn send(&mut self, payload: &str, seq: u64) -> Result<Reply>;
}

pub fn payload(template: &str, vu: usize, seq: u64) -> Result<String> {
    let mut result = template
        .replace("{{vu_id}}", &vu.to_string())
        .replace("{{seq}}", &seq.to_string())
        .replace(
            "{{timestamp_ms}}",
            &chrono::Utc::now().timestamp_millis().to_string(),
        );
    while result.contains("{{uuid}}") {
        result = result.replacen("{{uuid}}", &uuid::Uuid::new_v4().to_string(), 1);
    }
    while let Some(start) = result.find("{{rand_int:") {
        let end = result[start..]
            .find("}}")
            .context("unterminated rand_int token")?
            + start;
        let args = &result[start + 11..end];
        let (lo, hi) = args
            .split_once(':')
            .context("rand_int requires two bounds")?;
        let lo: i64 = lo.parse().context("invalid rand_int lower bound")?;
        let hi: i64 = hi.parse().context("invalid rand_int upper bound")?;
        if lo > hi {
            bail!("rand_int lower bound exceeds upper bound");
        }
        let number = rand::thread_rng().gen_range(lo..=hi).to_string();
        result.replace_range(start..end + 2, &number);
    }
    Ok(result)
}

pub fn target_url(c: &Config) -> Result<url::Url> {
    let mut url = url::Url::parse(c.target.as_deref().unwrap())?;
    for pair in &c.query {
        let (key, value) = pair.split_once('=').context("invalid query")?;
        url.query_pairs_mut().append_pair(key, value);
    }
    Ok(url)
}

pub async fn connect(
    c: &Config,
    client: &reqwest::Client,
    vu: usize,
) -> Result<Box<dyn LoadTarget>> {
    let protocol = c.protocol.unwrap();
    if protocol == Protocol::Http {
        return Ok(Box::new(Http {
            client: client.clone(),
            url: target_url(c)?.to_string(),
            method: c
                .method
                .as_deref()
                .unwrap_or("GET")
                .parse()
                .context("invalid HTTP method")?,
            timeout: Duration::from_millis(c.timeout.unwrap_or(5000)),
        }));
    }
    let mut url = target_url(c)?;
    if protocol == Protocol::Socketio {
        let scheme = match url.scheme() {
            "http" => "ws",
            "https" => "wss",
            s => s,
        }
        .to_owned();
        url.set_scheme(&scheme)
            .map_err(|_| anyhow!("invalid Socket.io scheme"))?;
        if url.path() == "/" {
            url.set_path("/socket.io/");
        }
        url.query_pairs_mut()
            .append_pair("EIO", "4")
            .append_pair("transport", "websocket");
    }
    let mut request = url.as_str().into_client_request()?;
    for h in &c.headers {
        let (name, value) = h.split_once(':').context("headers must be KEY:VALUE")?;
        request.headers_mut().insert(
            reqwest::header::HeaderName::from_bytes(name.trim().as_bytes())?,
            reqwest::header::HeaderValue::from_str(value.trim())?,
        );
    }
    let timeout = Duration::from_millis(c.timeout.unwrap_or(5000));
    let (mut socket, _) = tokio::time::timeout(timeout, connect_async(request))
        .await
        .context("HandshakeTimeout")?
        .context("connection failed")?;
    if protocol == Protocol::Ws {
        return Ok(Box::new(WebSocket {
            session: Session::new(socket, false, c.wait_ack),
            timeout,
            wait: c.wait_ack,
            binary: c.binary,
        }));
    }
    let namespace = c.namespace.clone().unwrap_or_else(|| "/".into());
    if !namespace.starts_with('/') {
        bail!("namespace must start with /");
    }
    let open = match read_text(&mut socket, timeout).await {
        Err(error) if error.to_string() == "timeout" => {
            return Err(error.context("HandshakeTimeout"))
        }
        result => result?,
    };
    if !open.starts_with('0') {
        bail!("invalid Engine.IO open packet: {open}");
    }
    let auth = c.auth.as_deref().unwrap_or("");
    let connect_packet = if namespace == "/" {
        format!("40{auth}")
    } else {
        format!("40{namespace},{auth}")
    };
    socket.send(Message::Text(connect_packet.into())).await?;
    loop {
        let packet = match read_text(&mut socket, timeout).await {
            Err(error) if error.to_string() == "timeout" => {
                return Err(error.context("HandshakeTimeout"))
            }
            result => result?,
        };
        if packet == "2" {
            socket.send(Message::Text("3".into())).await?;
            continue;
        }
        if packet.starts_with("44") {
            bail!("Socket.io namespace rejected: {packet}");
        }
        if (namespace == "/" && (packet == "40" || packet.starts_with("40{")))
            || (namespace != "/" && packet.starts_with(&format!("40{namespace},")))
        {
            break;
        }
        bail!("unexpected Socket.io handshake packet: {packet}");
    }
    let mut target = SocketIo {
        session: Session::new(socket, true, c.wait_ack),
        timeout,
        wait: c.wait_ack,
        namespace,
        event: c.event.clone().unwrap_or_else(|| "message".into()),
    };
    for (index, step) in c.join.iter().enumerate() {
        let (event, body) = step.split_once('=').context("invalid join step")?;
        let body = payload(body, vu, 0).context("PayloadSerializeError")?;
        target
            .emit(event, &body, u64::MAX - index as u64)
            .await
            .context("room join failed")?;
    }
    Ok(Box::new(target))
}

struct Http {
    client: reqwest::Client,
    url: String,
    method: reqwest::Method,
    timeout: Duration,
}
#[async_trait]
impl LoadTarget for Http {
    async fn send(&mut self, payload: &str, _: u64) -> Result<Reply> {
        let response = self
            .client
            .request(self.method.clone(), &self.url)
            .timeout(self.timeout)
            .body(payload.to_owned())
            .send()
            .await?;
        let status = response.status();
        let body = response.bytes().await?;
        if !status.is_success() {
            bail!("HttpStatus({})", status.as_u16());
        }
        Ok(Reply {
            tx: payload.len() as u64,
            rx: body.len() as u64,
            response: Some(String::from_utf8_lossy(&body).into_owned()),
        })
    }
}

struct Session {
    writer: Arc<Mutex<SplitSink<Socket, Message>>>,
    incoming: mpsc::Receiver<Result<String, String>>,
    reader: tokio::task::JoinHandle<()>,
}

impl Session {
    fn new(socket: Socket, engine_io: bool, receive_messages: bool) -> Self {
        let (writer, mut reader) = socket.split();
        let writer = Arc::new(Mutex::new(writer));
        let writer_task = writer.clone();
        let (tx, incoming) = mpsc::channel(1024);
        let reader = tokio::spawn(async move {
            while let Some(message) = reader.next().await {
                let result = match message {
                    Ok(Message::Text(text)) if engine_io && text == "2" => {
                        if let Err(e) = writer_task
                            .lock()
                            .await
                            .send(Message::Text("3".into()))
                            .await
                        {
                            let _ = tx.try_send(Err(e.to_string()));
                            break;
                        }
                        continue;
                    }
                    Ok(Message::Ping(data)) => {
                        if let Err(e) = writer_task.lock().await.send(Message::Pong(data)).await {
                            let _ = tx.try_send(Err(e.to_string()));
                            break;
                        }
                        continue;
                    }
                    Ok(Message::Text(text)) => Ok(text.to_string()),
                    Ok(Message::Binary(data)) => Ok(String::from_utf8_lossy(&data).into_owned()),
                    Ok(Message::Close(_)) => Err("SocketDisconnected".into()),
                    Err(e) => Err(format!("SocketDisconnected: {e}")),
                    _ => continue,
                };
                let failed = result.is_err();
                if !receive_messages && !failed {
                    continue;
                }
                if tx.try_send(result).is_err() || failed {
                    break;
                }
            }
        });
        Self {
            writer,
            incoming,
            reader,
        }
    }

    async fn send(&mut self, message: Message, timeout: Duration) -> Result<()> {
        tokio::time::timeout(timeout, async {
            self.writer.lock().await.send(message).await
        })
        .await
        .context("send timeout")??;
        Ok(())
    }

    async fn receive(&mut self, timeout: Duration) -> Result<String> {
        match tokio::time::timeout(timeout, self.incoming.recv())
            .await
            .context("timeout")?
        {
            Some(Ok(text)) => Ok(text),
            Some(Err(error)) => bail!("{error}"),
            None => bail!("SocketDisconnected: receive loop stopped or queue overflowed"),
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

struct WebSocket {
    session: Session,
    timeout: Duration,
    wait: bool,
    binary: bool,
}
#[async_trait]
impl LoadTarget for WebSocket {
    async fn send(&mut self, payload: &str, _: u64) -> Result<Reply> {
        let message = if self.binary {
            Message::Binary(payload.as_bytes().to_vec().into())
        } else {
            Message::Text(payload.to_owned().into())
        };
        self.session.send(message, self.timeout).await?;
        let response = if self.wait {
            Some(self.session.receive(self.timeout).await?)
        } else {
            None
        };
        Ok(Reply {
            tx: payload.len() as u64,
            rx: response.as_ref().map_or(0, |s| s.len() as u64),
            response,
        })
    }
}

struct SocketIo {
    session: Session,
    timeout: Duration,
    wait: bool,
    namespace: String,
    event: String,
}
#[async_trait]
impl LoadTarget for SocketIo {
    async fn send(&mut self, payload: &str, seq: u64) -> Result<Reply> {
        let event = self.event.clone();
        self.emit(&event, payload, seq).await
    }
}

impl SocketIo {
    async fn emit(&mut self, event: &str, payload: &str, seq: u64) -> Result<Reply> {
        let data = if payload.is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::from_str(payload).context("PayloadSerializeError")?
        };
        let args = serde_json::to_string(&serde_json::json!([event, data]))?;
        let ns = if self.namespace == "/" {
            String::new()
        } else {
            format!("{},", self.namespace)
        };
        let id = if self.wait {
            seq.to_string()
        } else {
            String::new()
        };
        let packet = format!("42{ns}{id}{args}");
        self.session
            .send(Message::Text(packet.clone().into()), self.timeout)
            .await?;
        let mut response = None;
        if self.wait {
            let deadline = tokio::time::Instant::now() + self.timeout;
            loop {
                let text = match self
                    .session
                    .receive(deadline.saturating_duration_since(tokio::time::Instant::now()))
                    .await
                {
                    Ok(text) => text,
                    Err(error) if error.to_string() == "timeout" => {
                        return Err(error.context("AckTimeout"))
                    }
                    Err(error) => return Err(error),
                };
                if text.starts_with(&format!("43{ns}{seq}[")) {
                    response = Some(text);
                    break;
                }
                if text.starts_with("41") {
                    bail!("SocketDisconnected: {text}");
                }
            }
        }
        Ok(Reply {
            tx: packet.len() as u64,
            rx: response.as_ref().map_or(0, |s| s.len() as u64),
            response,
        })
    }
}

async fn read_text(socket: &mut Socket, timeout: Duration) -> Result<String> {
    tokio::time::timeout(timeout, async {
        loop {
            match socket.next().await {
                Some(Ok(Message::Text(s))) => return Ok(s.to_string()),
                Some(Ok(Message::Binary(b))) => return Ok(String::from_utf8_lossy(&b).into_owned()),
                Some(Ok(Message::Ping(b))) => socket.send(Message::Pong(b)).await?,
                Some(Ok(Message::Close(_))) | None => bail!("SocketDisconnected"),
                Some(Err(e)) => return Err(e.into()),
                _ => {}
            }
        }
    })
    .await
    .context("timeout")?
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    fn config(target: String, protocol: Protocol) -> Config {
        Config {
            target: Some(target),
            protocol: Some(protocol),
            wait_ack: true,
            timeout: Some(1000),
            ..Config::default()
        }
    }

    #[test]
    fn expands_tokens_and_rejects_bad_ranges() {
        let value = payload(
            "{{vu_id}} {{seq}} {{rand_int:4:4}} {{uuid}} {{timestamp_ms}}",
            2,
            7,
        )
        .unwrap();
        let parts: Vec<_> = value.split_whitespace().collect();
        assert_eq!(&parts[..3], &["2", "7", "4"]);
        assert!(uuid::Uuid::parse_str(parts[3]).is_ok());
        assert!(parts[4].parse::<i64>().is_ok());
        assert!(payload("{{rand_int:5:4}}", 0, 0).is_err());
        assert!(payload("{{rand_int:1:2", 0, 0).is_err());
    }

    #[tokio::test]
    async fn websocket_receives_echo() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let message = socket.next().await.unwrap().unwrap();
            socket.send(message).await.unwrap();
        });
        let c = config(format!("ws://{addr}/"), Protocol::Ws);
        let mut target = connect(&c, &reqwest::Client::new(), 0).await.unwrap();
        let reply = target.send("hello", 0).await.unwrap();
        assert_eq!(reply.response.as_deref(), Some("hello"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn websocket_sends_binary_frames() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let message = socket.next().await.unwrap().unwrap();
            assert!(message.is_binary());
            socket.send(message).await.unwrap();
        });
        let mut c = config(format!("ws://{addr}/"), Protocol::Ws);
        c.binary = true;
        let mut target = connect(&c, &reqwest::Client::new(), 0).await.unwrap();
        assert_eq!(
            target.send("hello", 0).await.unwrap().response.as_deref(),
            Some("hello")
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn socketio_heartbeat_namespace_and_ack() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            socket
                .send(Message::Text(
                    r#"0{"sid":"test","pingInterval":25000,"pingTimeout":20000}"#.into(),
                ))
                .await
                .unwrap();
            assert_eq!(
                socket.next().await.unwrap().unwrap().to_text().unwrap(),
                r#"40/chat,{"token":"abc"}"#
            );
            socket
                .send(Message::Text(r#"40/chat,{"sid":"1"}"#.into()))
                .await
                .unwrap();
            socket.send(Message::Text("2".into())).await.unwrap();
            let first = socket
                .next()
                .await
                .unwrap()
                .unwrap()
                .to_text()
                .unwrap()
                .to_owned();
            let second = socket
                .next()
                .await
                .unwrap()
                .unwrap()
                .to_text()
                .unwrap()
                .to_owned();
            assert!(first == "3" || second == "3");
            let join = r#"42/chat,18446744073709551615["join",{"room":"lobby"}]"#;
            assert!(first == join || second == join);
            socket
                .send(Message::Text(
                    r#"43/chat,18446744073709551615["joined"]"#.into(),
                ))
                .await
                .unwrap();
            let packet = socket
                .next()
                .await
                .unwrap()
                .unwrap()
                .to_text()
                .unwrap()
                .to_owned();
            assert_eq!(packet, r#"42/chat,7["message",{"x":1}]"#);
            socket
                .send(Message::Text(r#"43/chat,7[{"ok":true}]"#.into()))
                .await
                .unwrap();
        });
        let mut c = config(format!("http://{addr}/"), Protocol::Socketio);
        c.namespace = Some("/chat".into());
        c.auth = Some(r#"{"token":"abc"}"#.into());
        c.join = vec![r#"join={"room":"lobby"}"#.into()];
        let mut target = connect(&c, &reqwest::Client::new(), 0).await.unwrap();
        let reply = target.send(r#"{"x":1}"#, 7).await.unwrap();
        assert_eq!(reply.response.as_deref(), Some(r#"43/chat,7[{"ok":true}]"#));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn http_status_is_reported() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = [0; 4096];
            stream.read(&mut buf).await.unwrap();
            stream
                .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
        });
        let c = config(format!("http://{addr}/"), Protocol::Http);
        let mut target = connect(&c, &reqwest::Client::new(), 0).await.unwrap();
        let error = target.send("", 0).await.err().unwrap();
        assert_eq!(crate::metrics::category(&error), "HttpStatus(503)");
        server.await.unwrap();
    }
}
