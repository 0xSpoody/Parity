use anyhow::{Context as _, Result, ensure};
use bytes::Bytes;
use clap::ValueEnum;
use futures_util::{SinkExt, StreamExt};
use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer},
};
use std::{
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::{TcpListener, TcpSocket, TcpStream},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{Message, protocol::WebSocketConfig},
};
use tokio_websockets::{ClientBuilder, Limits, ServerBuilder};

use crate::model::MAX_FRAME;

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum Mode {
    Tungstenite,
    Websockets,
    Quinn,
    Hybrid,
}

impl Mode {
    pub fn quic(self) -> bool {
        matches!(self, Self::Quinn | Self::Hybrid)
    }
    pub fn hybrid(self) -> bool {
        matches!(self, Self::Hybrid)
    }
}

pub struct Tls {
    client: Arc<ClientConfig>,
    server: Arc<ServerConfig>,
}
impl Tls {
    pub fn synthetic() -> Result<Self> {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
        let mut trust = RootCertStore::empty();
        trust.add(cert.der().clone())?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let client = ClientConfig::builder_with_provider(Arc::clone(&provider))
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_root_certificates(trust)
            .with_no_client_auth();
        let server = ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.der().clone()],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(signing_key.serialize_der())),
            )?;
        Ok(Self {
            client: Arc::new(client),
            server: Arc::new(server),
        })
    }
}

#[derive(Default)]
pub struct BytesOnSocket {
    sent: AtomicU64,
    received: AtomicU64,
}
impl BytesOnSocket {
    pub fn add(&self, sent: u64, received: u64) {
        self.sent.fetch_add(sent, Ordering::Relaxed);
        self.received.fetch_add(received, Ordering::Relaxed);
    }
    pub fn counts(&self) -> (u64, u64) {
        (
            self.sent.load(Ordering::Relaxed),
            self.received.load(Ordering::Relaxed),
        )
    }
}

pub struct Counted {
    inner: TcpStream,
    counter: Arc<BytesOnSocket>,
}
impl AsyncRead for Counted {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buffer.filled().len();
        let result = Pin::new(&mut self.inner).poll_read(cx, buffer);
        self.counter.add(0, (buffer.filled().len() - before) as u64);
        result
    }
}
impl AsyncWrite for Counted {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.inner).poll_write(cx, buffer);
        if let Poll::Ready(Ok(n)) = result {
            self.counter.add(n as u64, 0);
        }
        result
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

struct QuicSide {
    connection: quinn::Connection,
    send: quinn::SendStream,
    recv: quinn::RecvStream,
}

enum Socket<S> {
    Tung(Box<WebSocketStream<S>>),
    Ws(Box<tokio_websockets::WebSocketStream<S>>),
    Quic(QuicSide),
}
pub struct Client(Socket<tokio_rustls::client::TlsStream<TcpStream>>);
pub struct Server(Socket<tokio_rustls::server::TlsStream<Counted>>);

pub enum Listener {
    Tcp(TcpListener),
    Quic(quinn::Endpoint),
}
impl Listener {
    pub async fn local(mode: Mode, tls: &Tls) -> Result<Self> {
        let address = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        if !mode.quic() {
            return Ok(Self::Tcp(TcpListener::bind(address).await?));
        }
        let mut server = (*tls.server).clone();
        server.alpn_protocols = vec![b"parity-eval/1".to_vec()];
        // QUIC early data is left disabled. Idempotent display and future
        // execution requests must never implicitly share a replay policy.
        let mut configuration = quinn::ServerConfig::with_crypto(Arc::new(
            quinn::crypto::rustls::QuicServerConfig::try_from(server)?,
        ));
        configuration.transport_config(Arc::new(quic_limits(mode)));
        Ok(Self::Quic(quinn::Endpoint::server(configuration, address)?))
    }
    pub fn address(&self) -> Result<SocketAddr> {
        Ok(match self {
            Self::Tcp(v) => v.local_addr()?,
            Self::Quic(v) => v.local_addr()?,
        })
    }
    pub async fn accept(
        &self,
        mode: Mode,
        tls: Arc<ServerConfig>,
        counter: Arc<BytesOnSocket>,
    ) -> Result<impl Future<Output = Result<Server>> + use<>> {
        let pending = match self {
            Self::Tcp(listener) => Incoming::Tcp(listener.accept().await?.0),
            Self::Quic(listener) => Incoming::Quic(Box::new(
                listener.accept().await.context("QUIC listener closed")?,
            )),
        };
        Ok(async move {
            let socket = match pending {
                Incoming::Tcp(tcp) => {
                    tcp.set_nodelay(true)?;
                    let stream = tokio_rustls::TlsAcceptor::from(tls)
                        .accept(Counted {
                            inner: tcp,
                            counter,
                        })
                        .await?;
                    if matches!(mode, Mode::Tungstenite) {
                        Socket::Tung(Box::new(
                            tokio_tungstenite::accept_async_with_config(
                                stream,
                                Some(tung_config()),
                            )
                            .await?,
                        ))
                    } else {
                        Socket::Ws(Box::new(
                            ServerBuilder::new()
                                .limits(ws_limits())
                                .accept(stream)
                                .await?
                                .1,
                        ))
                    }
                }
                Incoming::Quic(accept) => {
                    let connection = (*accept).await?;
                    let (send, recv) = connection.accept_bi().await?;
                    Socket::Quic(QuicSide {
                        connection,
                        send,
                        recv,
                    })
                }
            };
            Ok(Server(socket))
        })
    }
    pub async fn idle(&self) {
        if let Self::Quic(endpoint) = self {
            endpoint.wait_idle().await;
        }
    }
}

enum Incoming {
    Tcp(TcpStream),
    Quic(Box<quinn::Incoming>),
}

fn quic_limits(mode: Mode) -> quinn::TransportConfig {
    let mut config = quinn::TransportConfig::default();
    config
        .max_concurrent_bidi_streams(4_u8.into())
        .max_concurrent_uni_streams(4_u8.into())
        .receive_window((512 * 1024_u32).into())
        .stream_receive_window((128 * 1024_u32).into())
        .send_window(512 * 1024)
        .datagram_receive_buffer_size(mode.hybrid().then_some(64 * 1024))
        .datagram_send_buffer_size(if mode.hybrid() { 64 * 1024 } else { 0 });
    config
}
fn tung_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .read_buffer_size(4096)
        .write_buffer_size(0)
        .max_write_buffer_size(MAX_FRAME * 2)
        .max_message_size(Some(MAX_FRAME))
        .max_frame_size(Some(MAX_FRAME))
}
fn ws_limits() -> Limits {
    Limits::default().max_payload_len(Some(MAX_FRAME))
}

pub fn client_tls(tls: &Tls) -> Arc<ClientConfig> {
    Arc::clone(&tls.client)
}
pub fn server_tls(tls: &Tls) -> Arc<ServerConfig> {
    Arc::clone(&tls.server)
}

pub fn client_endpoint(mode: Mode, tls: &Tls) -> Result<Option<quinn::Endpoint>> {
    if !mode.quic() {
        return Ok(None);
    }
    let mut config = (*tls.client).clone();
    config.alpn_protocols = vec![b"parity-eval/1".to_vec()];
    let mut client = quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(config)?,
    ));
    client.transport_config(Arc::new(quic_limits(mode)));
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse()?)?;
    endpoint.set_default_client_config(client);
    Ok(Some(endpoint))
}

pub async fn connect(
    mode: Mode,
    addr: SocketAddr,
    tls: Arc<ClientConfig>,
    quic: Option<quinn::Endpoint>,
    tcp_source: Option<Ipv4Addr>,
) -> Result<Client> {
    let socket = if let Some(endpoint) = quic {
        let connection = endpoint.connect(addr, "localhost")?.await?;
        let (send, recv) = connection.open_bi().await?;
        Socket::Quic(QuicSide {
            connection,
            send,
            recv,
        })
    } else {
        let tcp = if let Some(source) = tcp_source {
            let socket = TcpSocket::new_v4()?;
            socket.bind(SocketAddr::new(source.into(), 0))?;
            socket.connect(addr).await?
        } else {
            TcpStream::connect(addr).await?
        };
        tcp.set_nodelay(true)?;
        let stream = tokio_rustls::TlsConnector::from(tls)
            .connect("localhost".try_into()?, tcp)
            .await?;
        let url = format!("wss://localhost:{}/", addr.port());
        if matches!(mode, Mode::Tungstenite) {
            Socket::Tung(Box::new(
                tokio_tungstenite::client_async_with_config(url, stream, Some(tung_config()))
                    .await?
                    .0,
            ))
        } else {
            Socket::Ws(Box::new(
                ClientBuilder::new()
                    .uri(&url)?
                    .limits(ws_limits())
                    .connect_on(stream)
                    .await?
                    .0,
            ))
        }
    };
    Ok(Client(socket))
}

impl<S: AsyncRead + AsyncWrite + Unpin> Socket<S> {
    async fn send(&mut self, bytes: Bytes) -> Result<()> {
        ensure!(bytes.len() <= MAX_FRAME, "outgoing frame bound");
        match self {
            Self::Tung(ws) => ws.send(Message::Binary(bytes)).await?,
            Self::Ws(ws) => ws.send(tokio_websockets::Message::binary(bytes)).await?,
            Self::Quic(quic) => {
                AsyncWriteExt::write_u32(&mut quic.send, bytes.len() as u32).await?;
                quic.send.write_all(&bytes).await?;
            }
        }
        Ok(())
    }
    async fn recv(&mut self) -> Result<Bytes> {
        match self {
            Self::Tung(ws) => loop {
                match ws.next().await.context("socket closed")?? {
                    Message::Binary(bytes) => return Ok(bytes),
                    Message::Ping(_) => ws.flush().await?,
                    Message::Pong(_) => (),
                    _ => anyhow::bail!("expected binary"),
                }
            },
            Self::Ws(ws) => loop {
                let msg = ws.next().await.context("socket closed")??;
                if msg.is_binary() {
                    return Ok(msg.into_payload().into());
                }
                if msg.is_ping() {
                    ws.flush().await?;
                } else {
                    ensure!(msg.is_pong(), "expected binary");
                }
            },
            Self::Quic(quic) => {
                let length = quic.recv.read_u32().await? as usize;
                ensure!(length <= MAX_FRAME, "QUIC frame bound");
                let mut bytes = vec![0; length];
                quic.recv.read_exact(&mut bytes).await?;
                Ok(bytes.into())
            }
        }
    }
}

impl Client {
    pub async fn send(&mut self, bytes: Bytes) -> Result<()> {
        self.0.send(bytes).await
    }
    pub async fn receive(&mut self) -> Result<Bytes> {
        self.0.recv().await
    }
    pub fn datagrams(&self) -> Option<quinn::Connection> {
        match &self.0 {
            Socket::Quic(quic) => Some(quic.connection.clone()),
            _ => None,
        }
    }
}
impl Server {
    pub async fn send(&mut self, bytes: Bytes) -> Result<()> {
        self.0.send(bytes).await
    }
    pub async fn receive(&mut self) -> Result<Bytes> {
        self.0.recv().await
    }
    pub fn datagram(&self, bytes: Bytes) -> Result<()> {
        let Socket::Quic(quic) = &self.0 else {
            anyhow::bail!("not a QUIC socket");
        };
        ensure!(
            quic.connection
                .max_datagram_size()
                .is_some_and(|limit| bytes.len() <= limit),
            "datagram MTU"
        );
        quic.connection.send_datagram(bytes)?;
        Ok(())
    }
    pub fn datagram_limit(&self) -> Option<usize> {
        match &self.0 {
            Socket::Quic(q) => q.connection.max_datagram_size(),
            _ => None,
        }
    }
    pub async fn cleanup(self, counter: &BytesOnSocket) {
        match self.0 {
            Socket::Quic(mut quic) => {
                let _ = quic.send.finish();
                let _ = tokio::time::timeout(Duration::from_secs(1), quic.send.stopped()).await;
                let stats = quic.connection.stats();
                counter.add(stats.udp_tx.bytes, stats.udp_rx.bytes);
                quic.connection.close(0_u8.into(), b"done");
            }
            Socket::Ws(mut ws) => {
                let _ = tokio::time::timeout(Duration::from_secs(1), ws.close()).await;
            }
            Socket::Tung(mut ws) => {
                let _ = tokio::time::timeout(Duration::from_secs(1), ws.close()).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::timeout;

    #[tokio::test]
    async fn rejects_untrusted_tls_peer() {
        let trusted = Tls::synthetic().unwrap();
        let wrong = Tls::synthetic().unwrap();
        for mode in [Mode::Tungstenite, Mode::Websockets, Mode::Quinn] {
            let listener = Listener::local(mode, &trusted).await.unwrap();
            let dial = connect(
                mode,
                listener.address().unwrap(),
                client_tls(&wrong),
                client_endpoint(mode, &wrong).unwrap(),
                None,
            );
            let server = async {
                listener
                    .accept(
                        mode,
                        server_tls(&trusted),
                        Arc::new(BytesOnSocket::default()),
                    )
                    .await
                    .unwrap()
                    .await
            };
            let (dial, server) =
                timeout(Duration::from_secs(5), async { tokio::join!(dial, server) })
                    .await
                    .unwrap();
            assert!(dial.is_err() && server.is_err());
        }
    }

    #[tokio::test]
    async fn quic_separate_stream_progress_and_oversized_rejection() {
        timeout(Duration::from_secs(5), async {
            let mode = Mode::Quinn;
            let tls = Tls::synthetic().unwrap();
            let listener = Listener::local(mode, &tls).await.unwrap();
            let endpoint = client_endpoint(mode, &tls).unwrap();
            let dial = async {
                let mut client = connect(
                    mode,
                    listener.address().unwrap(),
                    client_tls(&tls),
                    endpoint.clone(),
                    None,
                )
                .await
                .unwrap();
                client.send(Bytes::from_static(b"greeting")).await.unwrap();
                client
            };
            let server = async {
                listener
                    .accept(mode, server_tls(&tls), Arc::new(BytesOnSocket::default()))
                    .await
                    .unwrap()
                    .await
                    .unwrap()
            };
            let (mut client, mut server) = tokio::join!(dial, server);
            assert_eq!(server.receive().await.unwrap(), &b"greeting"[..]);
            let Socket::Quic(side) = &mut client.0 else {
                unreachable!()
            };
            let mut bulk = side.connection.open_uni().await.unwrap();
            let bulk = tokio::spawn(async move { bulk.write_all(&vec![0; 1024 * 1024]).await });
            let Socket::Quic(remote) = &server.0 else {
                unreachable!()
            };
            let blocked = remote.connection.accept_uni().await.unwrap();
            AsyncWriteExt::write_u32(&mut side.send, (MAX_FRAME + 1) as u32)
                .await
                .unwrap();
            assert_eq!(
                server.receive().await.unwrap_err().to_string(),
                "QUIC frame bound"
            );
            assert!(
                !bulk.is_finished(),
                "bulk writer unexpectedly completed without a reader"
            );
            bulk.abort();
            let _ = bulk.await;
            drop(blocked);
            drop(client);
            drop(server);
            listener.idle().await;
            endpoint.unwrap().wait_idle().await;
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn websocket_ping_pong_on_encrypted_connections() {
        timeout(Duration::from_secs(5), async {
            for mode in [Mode::Tungstenite, Mode::Websockets] {
                let tls = Tls::synthetic().unwrap();
                let listener = Listener::local(mode, &tls).await.unwrap();
                let dial = connect(
                    mode,
                    listener.address().unwrap(),
                    client_tls(&tls),
                    None,
                    None,
                );
                let accept = async {
                    listener
                        .accept(mode, server_tls(&tls), Arc::new(BytesOnSocket::default()))
                        .await
                        .unwrap()
                        .await
                        .unwrap()
                };
                let (client, mut server) = tokio::join!(dial, accept);
                let mut client = client.unwrap();
                let payload = Bytes::from_static(b"parity");
                let client = async {
                    assert_eq!(client.receive().await.unwrap(), payload);
                };
                let server = async {
                    match &mut server.0 {
                        Socket::Ws(ws) => {
                            ws.send(tokio_websockets::Message::ping(payload.clone()))
                                .await
                                .unwrap();
                            ws.send(tokio_websockets::Message::binary(payload.clone()))
                                .await
                                .unwrap();
                            let pong = ws.next().await.unwrap().unwrap();
                            assert!(pong.is_pong());
                            assert_eq!(&*pong.into_payload(), &payload[..]);
                        }
                        Socket::Tung(ws) => {
                            ws.send(Message::Ping(payload.clone())).await.unwrap();
                            ws.send(Message::Binary(payload.clone())).await.unwrap();
                            assert_eq!(
                                ws.next().await.unwrap().unwrap(),
                                Message::Pong(payload.clone())
                            );
                        }
                        Socket::Quic(_) => unreachable!(),
                    }
                };
                tokio::join!(client, server);
            }
        })
        .await
        .unwrap();
    }
}
