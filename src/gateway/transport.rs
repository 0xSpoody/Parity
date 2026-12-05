use anyhow::{Result, ensure};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    io,
    net::SocketAddr,
    path::Path,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{Semaphore, watch},
    task::JoinSet,
    time::{interval, timeout},
};
use tokio_tungstenite::{
    Connector, WebSocketStream, accept_hdr_async_with_config, client_async_tls_with_config,
    tungstenite::{
        Message,
        client::IntoClientRequest,
        handshake::server::{Request, Response},
        http::{StatusCode as HttpStatus, header},
        protocol::WebSocketConfig,
    },
};

use super::{ERROR, Grant, Hub, MAX_INBOUND, MAX_OUTBOUND, RESYNC, Session, StatusCode, wire};

/// An HTTP authority for the private loopback listener.
pub fn local_host(value: &str) -> bool {
    value
        .parse::<tokio_tungstenite::tungstenite::http::uri::Authority>()
        .is_ok_and(|authority| {
            matches!(authority.host(), "localhost" | "127.0.0.1" | "[::1]")
                && !value.contains('@')
                && (value == authority.host() || authority.port_u16().is_some())
        })
}

pub fn server_tls(cert: &Path, key: &Path) -> Result<Arc<ServerConfig>> {
    let chain = CertificateDer::pem_file_iter(cert)?.collect::<std::result::Result<Vec<_>, _>>()?;
    let key = PrivateKeyDer::from_pem_file(key)?;
    configure_server(chain, key)
}

pub fn configure_server(
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
) -> Result<Arc<ServerConfig>> {
    Ok(Arc::new(
        ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_no_client_auth()
            .with_single_cert(chain, key)?,
    ))
}

pub fn client_tls(cert: &Path) -> Result<Arc<ClientConfig>> {
    trust(CertificateDer::pem_file_iter(cert)?.collect::<std::result::Result<Vec<_>, _>>()?)
}

pub fn trust(chain: Vec<CertificateDer<'static>>) -> Result<Arc<ClientConfig>> {
    let mut roots = RootCertStore::empty();
    for cert in chain {
        roots.add(cert)?;
    }
    ensure!(!roots.is_empty(), "missing TLS trust anchor");
    Ok(Arc::new(
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_root_certificates(roots)
            .with_no_client_auth(),
    ))
}

#[derive(Clone, Copy)]
pub struct SocketLimits {
    pub concurrent: usize,
    pub admissions_per_second: usize,
    pub handshake: Duration,
    pub write: Duration,
    pub heartbeat: Duration,
    pub idle: Duration,
    pub nodelay: bool,
}

impl Default for SocketLimits {
    fn default() -> Self {
        Self {
            concurrent: 1000,
            admissions_per_second: 256,
            handshake: Duration::from_secs(5),
            write: Duration::from_secs(2),
            heartbeat: Duration::from_secs(5),
            idle: Duration::from_secs(15),
            nodelay: true,
        }
    }
}

#[derive(Default)]
pub struct SocketMetrics {
    opened: AtomicU64,
    graceful: AtomicU64,
    failed: AtomicU64,
    failure_reasons: [AtomicU64; 8],
    rejected: AtomicU64,
    frames: AtomicU64,
    rows: AtomicU64,
    bytes: AtomicU64,
    egress: AtomicU64,
    ingress: AtomicU64,
    queue_high_us: AtomicU64,
    samples: Option<Mutex<SocketTimings>>,
}

#[derive(Clone, Default)]
pub struct SocketTimings {
    pub queue_ns: Vec<u64>,
    pub projection_age_ns: Vec<u64>,
    pub envelope_encode_ns: Vec<u64>,
    pub tls_write_flush_ns: Vec<u64>,
}

#[derive(Serialize)]
pub struct SocketReport {
    pub opened: u64,
    pub graceful: u64,
    pub failed: u64,
    pub failure_reasons: BTreeMap<&'static str, u64>,
    pub rejected: u64,
    pub frames: u64,
    pub rows: u64,
    pub payload_bytes: u64,
    pub encrypted_egress: u64,
    pub encrypted_ingress: u64,
    pub queue_high_us: u64,
}

impl SocketMetrics {
    pub fn instrumented() -> Self {
        Self {
            samples: Some(Mutex::new(SocketTimings::default())),
            ..Self::default()
        }
    }

    pub fn timings(&self) -> SocketTimings {
        self.samples
            .as_ref()
            .map_or_else(SocketTimings::default, |samples| {
                samples.lock().unwrap().clone()
            })
    }

    pub fn report(&self) -> SocketReport {
        let load = |value: &AtomicU64| value.load(Ordering::Relaxed);
        SocketReport {
            opened: load(&self.opened),
            graceful: load(&self.graceful),
            failed: load(&self.failed),
            failure_reasons: SocketFailure::NAMES
                .into_iter()
                .zip(self.failure_reasons.iter().map(load))
                .collect(),
            rejected: load(&self.rejected),
            frames: load(&self.frames),
            rows: load(&self.rows),
            payload_bytes: load(&self.bytes),
            encrypted_egress: load(&self.egress),
            encrypted_ingress: load(&self.ingress),
            queue_high_us: load(&self.queue_high_us),
        }
    }

    fn failed(&self, failure: SocketFailure) {
        self.failure_reasons[failure as usize].fetch_add(1, Ordering::Relaxed);
        self.failed.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SocketFailure {
    Tcp,
    Tls,
    Upgrade,
    Admission,
    HandshakeTimeout,
    AbruptPeerClose,
    SessionTimeout,
    Session,
}

impl SocketFailure {
    const NAMES: [&'static str; 8] = [
        "tcp",
        "tls",
        "upgrade",
        "admission",
        "handshake_timeout",
        "abrupt_peer_close",
        "session_timeout",
        "session",
    ];

    fn session(error: anyhow::Error) -> Self {
        use tokio_tungstenite::tungstenite::{Error, error::ProtocolError};
        match error.downcast_ref::<Error>() {
            Some(Error::Protocol(ProtocolError::ResetWithoutClosingHandshake)) => {
                return Self::AbruptPeerClose;
            }
            Some(Error::Io(error)) if peer_closed(error) => return Self::AbruptPeerClose,
            _ => {}
        }
        if error.downcast_ref::<io::Error>().is_some_and(peer_closed) {
            return Self::AbruptPeerClose;
        }
        if error.is::<tokio::time::error::Elapsed>() {
            return Self::SessionTimeout;
        }
        Self::Session
    }
}

fn peer_closed(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::UnexpectedEof
    )
}

struct Counted {
    stream: TcpStream,
    metrics: Arc<SocketMetrics>,
}

impl AsyncRead for Counted {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buffer.filled().len();
        let result = Pin::new(&mut self.stream).poll_read(cx, buffer);
        let added = buffer.filled().len() - before;
        if added > 0 {
            self.metrics
                .ingress
                .fetch_add(added as u64, Ordering::Relaxed);
        }
        result
    }
}

impl AsyncWrite for Counted {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write(cx, buffer);
        if let Poll::Ready(Ok(n)) = result {
            self.metrics.egress.fetch_add(n as u64, Ordering::Relaxed);
        }
        result
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

fn config(max: usize) -> WebSocketConfig {
    WebSocketConfig::default()
        .read_buffer_size(4096)
        .write_buffer_size(0)
        .max_write_buffer_size(MAX_OUTBOUND * 2)
        .max_frame_size(Some(max))
        .max_message_size(Some(max))
}

#[derive(Clone)]
pub struct Server {
    pub hub: Arc<Hub>,
    pub grant: Arc<Grant>,
    pub tls: Arc<ServerConfig>,
    pub limits: SocketLimits,
    pub metrics: Arc<SocketMetrics>,
}

impl Server {
    pub async fn serve(
        self,
        listener: TcpListener,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        ensure!(
            listener.local_addr()?.ip().is_loopback()
                && (self.hub.isolated() || self.grant.database_backed()),
            "loopback listener requires a database entitlement or isolated synthetic catalogue"
        );
        let limits = self.limits;
        ensure!(
            (1..=10_000).contains(&limits.concurrent)
                && (1..=20_000).contains(&limits.admissions_per_second)
                && !limits.handshake.is_zero()
                && !limits.write.is_zero()
                && !limits.heartbeat.is_zero()
                && limits.idle > limits.heartbeat,
            "invalid socket limits"
        );
        let gate = Arc::new(Semaphore::new(limits.concurrent));
        let mut tasks = JoinSet::new();
        let mut bucket = (Instant::now(), 0);
        while !*shutdown.borrow() {
            tokio::select! {
                biased;
                _=shutdown.changed()=>break,
                _=tasks.join_next(), if !tasks.is_empty()=>(),
                accepted=listener.accept()=>{
                    let (tcp,_)=accepted?;
                    if bucket.0.elapsed()>=Duration::from_secs(1) { bucket=(Instant::now(),0); }
                    if bucket.1>=limits.admissions_per_second {
                        self.metrics.rejected.fetch_add(1,Ordering::Relaxed);
                        continue;
                    }
                    bucket.1+=1;
                    let Ok(permit)=gate.clone().try_acquire_owned() else {
                        self.metrics.rejected.fetch_add(1,Ordering::Relaxed);
                        continue;
                    };
                    let server=self.clone();
                    tasks.spawn(async move {
                        let _permit=permit;
                        if let Err(failure) = server.connection(tcp).await {server.metrics.failed(failure);}
                    });
                }
            }
        }
        drop(listener);
        self.hub.shutdown();
        let drain = async { while tasks.join_next().await.is_some() {} };
        if timeout(limits.handshake + limits.write, drain)
            .await
            .is_err()
        {
            tasks.shutdown().await;
        }
        Ok(())
    }

    #[expect(
        clippy::result_large_err,
        reason = "Tungstenite's upgrade callback owns the HTTP denial response"
    )]
    async fn connection(&self, tcp: TcpStream) -> std::result::Result<(), SocketFailure> {
        tcp.set_nodelay(self.limits.nodelay)
            .map_err(|_| SocketFailure::Tcp)?;
        let (socket, session) = timeout(self.limits.handshake, async {
            let stream = tokio_rustls::TlsAcceptor::from(self.tls.clone())
                .accept(Counted {
                    stream: tcp,
                    metrics: self.metrics.clone(),
                })
                .await
                .map_err(|_| SocketFailure::Tls)?;
            let socket = accept_hdr_async_with_config(
                stream,
                |request: &Request, response: Response| {
                    if request.uri().path() == "/gateway/v1"
                        && request.uri().query().is_none()
                        && !request.headers().contains_key(header::ORIGIN)
                        && !request.headers().contains_key("sec-fetch-site")
                        && request
                            .headers()
                            .get(header::HOST)
                            .and_then(|h| h.to_str().ok())
                            .is_some_and(local_host)
                    {
                        Ok(response)
                    } else {
                        let mut denial =
                            tokio_tungstenite::tungstenite::handshake::server::ErrorResponse::new(
                                None,
                            );
                        *denial.status_mut() = HttpStatus::FORBIDDEN;
                        Err(denial)
                    }
                },
                Some(config(MAX_INBOUND)),
            )
            .await
            .map_err(|_| SocketFailure::Upgrade)?;
            Ok::<_, SocketFailure>((
                socket,
                self.hub
                    .connect(self.grant.clone())
                    .map_err(|_| SocketFailure::Admission)?,
            ))
        })
        .await
        .map_err(|_| SocketFailure::HandshakeTimeout)??;
        self.metrics.opened.fetch_add(1, Ordering::Relaxed);
        run(Wss(socket), session, self.limits, &self.metrics)
            .await
            .map_err(SocketFailure::session)?;
        self.metrics.graceful.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

enum Frame {
    Binary(Bytes),
    Pulse,
    Closing,
    Closed,
}

trait Frames {
    async fn receive(&mut self) -> Result<Frame>;
    async fn send(&mut self, data: Bytes) -> Result<()>;
    async fn ping(&mut self) -> Result<()>;
    async fn flush(&mut self) -> Result<()>;
    async fn acknowledge_close(&mut self) -> Result<()>;
    async fn close(&mut self);
}

struct Wss<S>(WebSocketStream<S>);

impl<S: AsyncRead + AsyncWrite + Unpin> Frames for Wss<S> {
    async fn receive(&mut self) -> Result<Frame> {
        Ok(match self.0.next().await.transpose()? {
            Some(Message::Binary(b)) => Frame::Binary(b),
            Some(Message::Ping(_) | Message::Pong(_)) => Frame::Pulse,
            Some(Message::Close(_)) => Frame::Closing,
            None => Frame::Closed,
            _ => anyhow::bail!("binary protocol required"),
        })
    }

    async fn send(&mut self, data: Bytes) -> Result<()> {
        self.0.send(Message::Binary(data)).await?;
        Ok(())
    }
    async fn ping(&mut self) -> Result<()> {
        self.0.send(Message::Ping(Bytes::new())).await?;
        Ok(())
    }
    async fn flush(&mut self) -> Result<()> {
        self.0.flush().await?;
        Ok(())
    }
    async fn acknowledge_close(&mut self) -> Result<()> {
        use tokio_tungstenite::tungstenite::Error;
        match self.0.flush().await {
            Ok(()) | Err(Error::ConnectionClosed | Error::AlreadyClosed) => {
                // Tungstenite can finish the handshake after writing the reply
                // to the TLS stream, before TLS flushes its own buffer.
                self.0.get_mut().flush().await?;
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }
    async fn close(&mut self) {
        let _ = self.0.close(None).await;
    }
}

async fn run(
    mut socket: impl Frames,
    session: Session,
    limits: SocketLimits,
    metrics: &SocketMetrics,
) -> Result<()> {
    let mut heartbeat = interval(limits.heartbeat);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut heard = Instant::now();
    let mut latest_command = Instant::now() - Duration::from_millis(50);
    loop {
        let mut output = tokio::select! {
            read=socket.receive()=>{
                match read? {
                    Frame::Closing=>{
                        timeout(limits.write,socket.acknowledge_close()).await??;
                        return Ok(());
                    }
                    Frame::Closed=>break,
                    Frame::Pulse=>timeout(limits.write,socket.flush()).await??,
                    Frame::Binary(bytes)=>{
                        ensure!(latest_command.elapsed() >= Duration::from_millis(20), "command rate");
                        latest_command=Instant::now();
                        let result=session.decode(&bytes).map_err(|_|StatusCode::Malformed).and_then(|cmd|session.subscribe(cmd));
                        if let Err(reason)=result && let Some(error)=session.error(reason) && session.allowed() {
                            timeout(limits.write,socket.send(session.encode(&error)?)).await??;
                        }
                    }
                }
                heard=Instant::now();
                continue;
            }
            _=heartbeat.tick()=>{
                ensure!(heard.elapsed()<limits.idle, "idle timeout");
                timeout(limits.write,socket.ping()).await??;
                continue;
            }
            output=next(&session)=>output,
        };
        let closed = output.envelope.kind == RESYNC;
        let encode_started = Instant::now();
        let Some(bytes) = session.seal(&mut output)? else {
            continue;
        };
        let write_started = Instant::now();
        let length = bytes.len();
        timeout(limits.write, socket.send(bytes)).await??;
        let number = metrics.frames.fetch_add(1, Ordering::Relaxed);
        metrics
            .rows
            .fetch_add(output.envelope.records.len() as u64, Ordering::Relaxed);
        metrics.bytes.fetch_add(length as u64, Ordering::Relaxed);
        metrics
            .queue_high_us
            .fetch_max(output.queue_age.as_micros() as u64, Ordering::Relaxed);
        if number.is_multiple_of(31)
            && let Some(samples) = &metrics.samples
        {
            let mut samples = samples.lock().unwrap();
            if samples.queue_ns.len() < 100_000 {
                samples.queue_ns.push(output.queue_age.as_nanos() as u64);
                samples
                    .envelope_encode_ns
                    .push(write_started.duration_since(encode_started).as_nanos() as u64);
                samples
                    .tls_write_flush_ns
                    .push(write_started.elapsed().as_nanos() as u64);
                if let Some(age) = output.quote_age {
                    samples.projection_age_ns.push(age.as_nanos() as u64);
                }
            }
        }
        if closed {
            break;
        }
        tokio::task::yield_now().await;
    }
    let _ = timeout(limits.write, socket.close()).await;
    Ok(())
}

async fn next(session: &Session) -> super::Outbound {
    loop {
        if let Some(out) = session.poll(false) {
            return out;
        }
        match session.batch_wait() {
            Some(wait) => {
                tokio::select! { _=session.changed()=>(), _=tokio::time::sleep(wait)=>(), }
            }
            None => {
                tokio::select! { _=session.changed()=>(), _=tokio::time::sleep(Duration::from_millis(250))=>(), }
            }
        }
    }
}

/// TLS and binary framing for the independently validating reference client.
pub struct Dial {
    websocket: Wss<tokio_tungstenite::MaybeTlsStream<TcpStream>>,
}

impl Dial {
    pub async fn connect(
        addr: SocketAddr,
        hostname: &str,
        tls: Arc<ClientConfig>,
        deadline: Duration,
    ) -> Result<Self> {
        ensure!(
            addr.ip().is_loopback(),
            "reference client is restricted to loopback"
        );
        timeout(deadline, async {
            let tcp = TcpStream::connect(addr).await?;
            tcp.set_nodelay(true)?;
            let request =
                format!("wss://{hostname}:{}/gateway/v1", addr.port()).into_client_request()?;
            let (ws, _) = client_async_tls_with_config(
                request,
                tcp,
                Some(config(MAX_OUTBOUND)),
                Some(Connector::Rustls(tls)),
            )
            .await?;
            Ok(Self { websocket: Wss(ws) })
        })
        .await?
    }

    pub async fn send(&mut self, bytes: Bytes) -> Result<()> {
        self.websocket.send(bytes).await
    }

    pub async fn receive(&mut self) -> Result<Option<Bytes>> {
        loop {
            match self.websocket.receive().await? {
                Frame::Binary(b) => return Ok(Some(b)),
                Frame::Pulse => self.websocket.flush().await?,
                Frame::Closing => {
                    self.websocket.acknowledge_close().await?;
                    return Ok(None);
                }
                Frame::Closed => return Ok(None),
            }
        }
    }

    pub async fn close(mut self) {
        let _ = timeout(Duration::from_millis(250), async {
            self.websocket.close().await;
            while let Ok(Frame::Binary(_) | Frame::Pulse) = self.websocket.receive().await {
                // Drain frames already in transit until the peer confirms.
            }
        })
        .await;
    }
}

pub fn is_error(frame: &wire::Envelope) -> bool {
    frame.kind == ERROR
}
