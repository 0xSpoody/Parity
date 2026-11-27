use anyhow::{Result, ensure};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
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
use subtle::ConstantTimeEq;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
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

pub struct Identity {
    digest: [u8; 32],
    grant: Arc<Grant>,
}

impl Identity {
    pub fn new(secret: &str, grant: Arc<Grant>) -> Result<Self> {
        ensure!(
            (32..=256).contains(&secret.len()) && secret.bytes().all(|b| b.is_ascii_graphic()),
            "isolated credential must be 32-256 printable non-space bytes"
        );
        Ok(Self {
            digest: Sha256::digest(secret.as_bytes()).into(),
            grant,
        })
    }

    fn authenticate(&self, request: &Request) -> bool {
        let Some(value) = request.headers().get(header::AUTHORIZATION) else {
            return false;
        };
        let Some(token) = value.as_bytes().strip_prefix(b"Bearer ") else {
            return false;
        };
        let hit =
            token.len() <= 256 && bool::from(self.digest.ct_eq(Sha256::digest(token).as_ref()));
        hit && self.grant.live(Instant::now())
    }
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
            rejected: load(&self.rejected),
            frames: load(&self.frames),
            rows: load(&self.rows),
            payload_bytes: load(&self.bytes),
            encrypted_egress: load(&self.egress),
            encrypted_ingress: load(&self.ingress),
            queue_high_us: load(&self.queue_high_us),
        }
    }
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
    pub identity: Arc<Identity>,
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
            listener.local_addr()?.ip().is_loopback() && self.hub.isolated(),
            "isolated synthetic listener only"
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
                        if server.connection(tcp).await.is_err() {server.metrics.failed.fetch_add(1,Ordering::Relaxed);}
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
    async fn connection(&self, tcp: TcpStream) -> Result<()> {
        tcp.set_nodelay(self.limits.nodelay)?;
        let (socket, session) = timeout(self.limits.handshake, async {
            let stream = tokio_rustls::TlsAcceptor::from(self.tls.clone())
                .accept(Counted {
                    stream: tcp,
                    metrics: self.metrics.clone(),
                })
                .await?;
            let socket = accept_hdr_async_with_config(
                stream,
                |request: &Request, response: Response| {
                    if request.uri().path() == "/gateway/v1"
                        && request.uri().query().is_none()
                        && !request.headers().contains_key(header::ORIGIN)
                        && self.identity.authenticate(request)
                    {
                        Ok(response)
                    } else {
                        let mut denial =
                            tokio_tungstenite::tungstenite::handshake::server::ErrorResponse::new(
                                None,
                            );
                        *denial.status_mut() = HttpStatus::UNAUTHORIZED;
                        Err(denial)
                    }
                },
                Some(config(MAX_INBOUND)),
            )
            .await?;
            Ok::<_, anyhow::Error>((socket, self.hub.connect(self.identity.grant.clone())?))
        })
        .await??;
        self.metrics.opened.fetch_add(1, Ordering::Relaxed);
        run(Wss(socket), session, self.limits, &self.metrics, None).await?;
        self.metrics.graceful.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

enum Frame {
    Binary(Bytes),
    Pulse,
    Closed,
}

trait Frames {
    async fn receive(&mut self) -> Result<Frame>;
    async fn send(&mut self, data: Bytes) -> Result<()>;
    async fn ping(&mut self) -> Result<()>;
    async fn flush(&mut self) -> Result<()>;
    async fn close(&mut self);
}

struct Wss<S>(WebSocketStream<S>);

pub async fn serve_private(
    stream: hyper::upgrade::Upgraded,
    session: Session,
    limits: SocketLimits,
    metrics: &SocketMetrics,
    mut lease: crate::identity::financial::PrivateLease,
) -> Result<()> {
    metrics.opened.fetch_add(1, Ordering::Relaxed);
    let socket = WebSocketStream::from_raw_socket(
        hyper_util::rt::TokioIo::new(stream),
        tokio_tungstenite::tungstenite::protocol::Role::Server,
        Some(config(MAX_INBOUND)),
    )
    .await;
    let result = run(Wss(socket), session, limits, metrics, Some(&mut lease)).await;
    if result.is_ok() {
        metrics.graceful.fetch_add(1, Ordering::Relaxed);
    } else {
        metrics.failed.fetch_add(1, Ordering::Relaxed);
    }
    result
}

impl<S: AsyncRead + AsyncWrite + Unpin> Frames for Wss<S> {
    async fn receive(&mut self) -> Result<Frame> {
        Ok(match self.0.next().await.transpose()? {
            Some(Message::Binary(b)) => Frame::Binary(b),
            Some(Message::Ping(_) | Message::Pong(_)) => Frame::Pulse,
            Some(Message::Close(_)) | None => Frame::Closed,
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
    async fn close(&mut self) {
        let _ = self.0.close(None).await;
    }
}

async fn run(
    mut socket: impl Frames,
    session: Session,
    limits: SocketLimits,
    metrics: &SocketMetrics,
    mut lease: Option<&mut crate::identity::financial::PrivateLease>,
) -> Result<()> {
    let mut heartbeat = interval(limits.heartbeat);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut heard = Instant::now();
    let mut latest_command = Instant::now() - Duration::from_millis(50);
    loop {
        let output = tokio::select! {
            _=async {
                match lease.as_deref_mut() {
                    Some(lease)=>lease.revoked().await,
                    None=>std::future::pending().await,
                }
            }, if lease.is_some()=>break,
            read=socket.receive()=>{
                match read? {
                    Frame::Closed=>break,
                    Frame::Pulse=>timeout(limits.write,socket.flush()).await??,
                    Frame::Binary(bytes)=>{
                        ensure!(latest_command.elapsed() >= Duration::from_millis(20), "command rate");
                        latest_command=Instant::now();
                        let result=session.decode(&bytes).map_err(|_|StatusCode::Malformed).and_then(|cmd|session.subscribe(cmd));
                        if let Err(reason)=result && let Some(error)=session.error(reason) && session.allowed()
                            && lease.as_deref().is_none_or(|lease| lease.valid()) {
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
        if !lease.as_deref().is_none_or(|lease| lease.valid()) {
            break;
        }
        if output.envelope.kind != RESYNC && !session.allowed() {
            continue;
        }
        let closed = output.envelope.kind == RESYNC;
        let encode_started = Instant::now();
        let bytes = session.encode(&output.envelope)?;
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
        secret: &str,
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
            let mut request =
                format!("wss://{hostname}:{}/gateway/v1", addr.port()).into_client_request()?;
            request
                .headers_mut()
                .insert(header::AUTHORIZATION, format!("Bearer {secret}").parse()?);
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
