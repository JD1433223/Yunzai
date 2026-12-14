use futures_util::{SinkExt, StreamExt};
use std::{env, error::Error, io, net::SocketAddr, sync::Arc, time::Duration};
use subtle::ConstantTimeEq as _;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async_with_config, connect_async_with_config,
    tungstenite::{
        Error as WsError, Message,
        client::IntoClientRequest,
        handshake::server::{ErrorResponse, Request},
        http::{HeaderMap, HeaderValue, StatusCode, Uri, header},
        protocol::{CloseFrame, WebSocketConfig, frame::coding::CloseCode},
    },
};

const PATH: &str = "/OneBotv11";
const SIZE: usize = 16 * 1024 * 1024;
const MAX_PEERS: usize = 16;
const HANDSHAKE: Duration = Duration::from_secs(5);
const IO: Duration = Duration::from_secs(15);
const FORWARD_HEADERS: [&str; 2] = ["x-self-id", "x-client-role"];
type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

struct Config {
    listen: SocketAddr,
    upstream: Uri,
    ingress_auth: HeaderValue,
    upstream_auth: Option<HeaderValue>,
}

impl Config {
    fn from_env() -> Result<Self> {
        let listen: SocketAddr = env::var("INGRESS_LISTEN")
            .unwrap_or_else(|_| "127.0.0.1:5801".into())
            .parse()?;
        if !listen.ip().is_loopback() {
            return Err("INGRESS_LISTEN must be a loopback address".into());
        }
        let upstream: Uri = env::var("INGRESS_UPSTREAM")
            .unwrap_or_else(|_| format!("ws://127.0.0.1:2536{PATH}"))
            .parse()?;
        if !valid_upstream(&upstream) {
            return Err("INGRESS_UPSTREAM must be ws://<numeric-loopback>:<port>/OneBotv11".into());
        }
        let token = env::var("INGRESS_TOKEN").map_err(|_| "set INGRESS_TOKEN")?;
        if !(24..=256).contains(&token.len()) || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err("INGRESS_TOKEN must contain 24–256 ASCII non-space characters".into());
        }
        let ingress_auth = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| "invalid INGRESS_TOKEN")?;
        let upstream_auth = match env::var("INGRESS_UPSTREAM_AUTH") {
            Ok(value) if !value.is_empty() => {
                Some(HeaderValue::from_str(&value).map_err(|_| "invalid INGRESS_UPSTREAM_AUTH")?)
            }
            Ok(_) | Err(env::VarError::NotPresent) => None,
            Err(_) => return Err("invalid INGRESS_UPSTREAM_AUTH".into()),
        };
        Ok(Self {
            listen,
            upstream,
            ingress_auth,
            upstream_auth,
        })
    }
}

fn valid_upstream(uri: &Uri) -> bool {
    uri.scheme_str() == Some("ws")
        && uri.path() == PATH
        && uri.query().is_none()
        && uri
            .authority()
            .and_then(|a| a.as_str().parse::<SocketAddr>().ok())
            .is_some_and(|a| a.ip().is_loopback())
}

fn ws_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .read_buffer_size(16 * 1024)
        .write_buffer_size(0)
        .max_write_buffer_size(SIZE + 64 * 1024)
        .max_message_size(Some(SIZE))
        .max_frame_size(Some(SIZE))
}

fn reject(status: StatusCode) -> ErrorResponse {
    let mut response = ErrorResponse::new(None);
    *response.status_mut() = status;
    response
}

#[allow(clippy::result_large_err)] // tungstenite's callback returns an owned HTTP error response
fn request_headers(
    req: &Request,
    secret: &HeaderValue,
) -> std::result::Result<HeaderMap, ErrorResponse> {
    if req.uri().path() != PATH || req.uri().query().is_some() {
        return Err(reject(StatusCode::NOT_FOUND));
    }
    let mut auth = req.headers().get_all(header::AUTHORIZATION).iter();
    if !auth
        .next()
        .is_some_and(|a| bool::from(a.as_bytes().ct_eq(secret.as_bytes())))
        || auth.next().is_some()
    {
        return Err(reject(StatusCode::UNAUTHORIZED));
    }
    let mut forwarded = HeaderMap::new();
    for name in FORWARD_HEADERS {
        let mut values = req.headers().get_all(name).iter();
        if let Some(v) = values.next() {
            let valid = match name {
                "x-self-id" => {
                    (1..=32).contains(&v.as_bytes().len())
                        && v.as_bytes().iter().all(u8::is_ascii_digit)
                }
                _ => v.as_bytes() == b"Universal",
            };
            if !valid || values.next().is_some() {
                return Err(reject(StatusCode::BAD_REQUEST));
            }
            forwarded.insert(name, v.clone());
        }
    }
    Ok(forwarded)
}

// Split each stream once: a blocked direction doesn't stop the other from reading.
// No application queue or JSON reserialization; a slow peer times out instead of
// holding unlimited messages. The WS library handles per-hop ping/pong.
async fn relay<A, B>(
    mut input: futures_util::stream::SplitStream<WebSocketStream<A>>,
    output: &mut futures_util::stream::SplitSink<WebSocketStream<B>, Message>,
) -> Result<()>
where
    A: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    B: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    while let Some(msg) = input.next().await {
        match msg? {
            msg @ (Message::Text(_) | Message::Binary(_)) => {
                timeout(IO, output.send(msg)).await??
            }
            Message::Close(close) => {
                let _ = timeout(
                    Duration::from_millis(700),
                    output.send(Message::Close(close)),
                )
                .await;
                return Ok(());
            }
            _ => {}
        }
    }
    Ok(())
}

async fn peer(stream: TcpStream, cfg: Arc<Config>) {
    let _ = stream.set_nodelay(true);
    let mut forwarded = HeaderMap::new();
    let accepted = timeout(
        HANDSHAKE,
        accept_hdr_async_with_config(
            stream,
            |req: &Request, result| {
                forwarded = request_headers(req, &cfg.ingress_auth)?;
                Ok(result)
            },
            Some(ws_config()),
        ),
    )
    .await;
    let Ok(Ok(mut downstream)) = accepted else {
        return;
    };
    let mut req = cfg
        .upstream
        .clone()
        .into_client_request()
        .expect("checked upstream");
    req.headers_mut().extend(forwarded);
    if let Some(auth) = &cfg.upstream_auth {
        req.headers_mut()
            .insert(header::AUTHORIZATION, auth.clone());
    }
    let opened = timeout(
        HANDSHAKE,
        connect_async_with_config(req, Some(ws_config()), true),
    )
    .await;
    let Ok(Ok((upstream, _))) = opened else {
        let _ = timeout(
            Duration::from_millis(700),
            downstream.close(Some(CloseFrame {
                code: CloseCode::Error,
                reason: "Yunzai upstream unavailable".into(),
            })),
        )
        .await;
        eprintln!("Yunzai upstream unavailable");
        return;
    };
    let (mut down_tx, down_rx) = downstream.split();
    let (mut up_tx, up_rx) = upstream.split();
    let result = tokio::select! {
        r = relay(down_rx, &mut up_tx) => r,
        r = relay(up_rx, &mut down_tx) => r,
    };
    if let Err(e) = &result {
        if !matches!(
            e.downcast_ref::<WsError>(),
            Some(WsError::ConnectionClosed | WsError::AlreadyClosed)
        ) {
            eprintln!("WebSocket pair ended with relay error");
        }
    }
    // Flush queued local close replies before releasing the socket pair.
    let _ = timeout(Duration::from_millis(250), async {
        let _ = tokio::join!(down_tx.flush(), up_tx.flush());
    })
    .await;
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let cfg = Arc::new(Config::from_env()?);
    let listener = TcpListener::bind(cfg.listen).await?;
    eprintln!(
        "Rust OneBot ingress listening on {}{}",
        listener.local_addr()?,
        PATH
    );
    let peers = Arc::new(Semaphore::new(MAX_PEERS));
    loop {
        let (stream, _) = match listener.accept().await {
            Ok(pair) => pair,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e.into()),
        };
        if let Ok(permit) = Arc::clone(&peers).try_acquire_owned() {
            let cfg = Arc::clone(&cfg);
            tokio::spawn(async move {
                let _limit = permit;
                peer(stream, cfg).await;
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fixed_local_upstream() {
        for good in ["ws://127.0.0.1:2536/OneBotv11", "ws://[::1]:2536/OneBotv11"] {
            assert!(valid_upstream(&good.parse().unwrap()), "{good}");
        }
        for bad in [
            "ws://localhost:2536/OneBotv11",
            "wss://127.0.0.1:2536/OneBotv11",
            "ws://127.0.0.1:2536/Other",
            "ws://127.0.0.1:2536/OneBotv11?x=1",
            "ws://192.0.2.1:2536/OneBotv11",
        ] {
            assert!(!valid_upstream(&bad.parse().unwrap()), "{bad}");
        }
    }
}
