//! Loopback protocol experiment over the existing engine and broker ledger.
use std::net::SocketAddr;

use super::*;
use crate::execution::{AccountReport, Capabilities, Session};
use anyhow::{bail, ensure};
use futures_util::{SinkExt, StreamExt};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::broadcast,
    task::JoinSet,
};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tokio_tungstenite::{
    accept_hdr_async, client_async,
    tungstenite::{
        Message, client::IntoClientRequest, handshake::server::Request, http::StatusCode,
    },
};

const MAX_MESSAGE: usize = 128 * 1024;
type ClientStream = BufReader<tokio_rustls::client::TlsStream<TcpStream>>;
type EventStream = tokio_tungstenite::WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>;

#[derive(Serialize, Deserialize)]
enum Call {
    Mutate(Dispatch),
    Lookup(Lookup),
    Account(Account, Uuid),
}

#[derive(Serialize, Deserialize)]
enum Reply {
    Mutation(Response),
    History(Option<Vec<Report>>),
    Account(Option<AccountReport>),
}

#[derive(Serialize, Deserialize)]
struct Envelope<T> {
    correlation: Uuid,
    payload: T,
}

struct Span {
    connect: Option<Duration>,
    encode: Duration,
    response: Duration,
    decode: Duration,
    request_bytes: usize,
    reply_bytes: usize,
}

struct LabClient {
    address: SocketAddr,
    trust: TlsConnector,
    token: Arc<str>,
    warm: bool,
    connection: Mutex<Option<ClientStream>>,
    spans: std::sync::Mutex<Vec<Span>>,
    capabilities: Capabilities,
}

// Strictly bounded fixture subset of HTTP/1.1. No redirects, dynamic
// destinations, chunked transfer, pipelining or automatic mutation retry.
async fn read_frame<R: AsyncBufRead + Unpin>(
    io: &mut R,
    first_line: &str,
    token: Option<&str>,
) -> Result<Option<Vec<u8>>> {
    let mut headers = Vec::new();
    loop {
        let remaining = 2048 - headers.len();
        ensure!(remaining > 0, "fixture header limit");
        let n = (&mut *io)
            .take(remaining as u64)
            .read_until(b'\n', &mut headers)
            .await?;
        if n == 0 && headers.is_empty() {
            return Ok(None);
        }
        ensure!(n > 0, "incomplete fixture headers");
        if headers.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let mut lines = std::str::from_utf8(&headers)?.split("\r\n");
    ensure!(lines.next() == Some(first_line), "fixture start line");
    let mut length = None;
    let mut authenticated = token.is_none();
    for line in lines.filter(|line| !line.is_empty()) {
        if let Some(value) = line.strip_prefix("Content-Length: ") {
            ensure!(
                length.replace(value.parse::<usize>()?).is_none(),
                "duplicate fixture body length"
            );
        }
        if let Some(expected) = token
            && let Some(value) = line.strip_prefix("Authorization: Bearer ")
        {
            ensure!(
                !authenticated && value == expected,
                "invalid synthetic credential"
            );
            authenticated = true;
        }
    }
    let size = length.ok_or_else(|| anyhow::anyhow!("missing fixture body length"))?;
    ensure!(
        authenticated && size <= MAX_MESSAGE,
        "fixture access or size"
    );
    let mut body = vec![0; size];
    io.read_exact(&mut body).await?;
    Ok(Some(body))
}

impl LabClient {
    async fn exchange(&self, call: Call) -> Option<Reply> {
        let mut cached = self.connection.lock().await;
        let (conn, reply, span) = self.request(cached.take(), call).await.ok()?;
        if self.warm {
            *cached = Some(conn);
        }
        self.spans.lock().unwrap().push(span);
        Some(reply)
    }

    async fn request(
        &self,
        existing: Option<ClientStream>,
        call: Call,
    ) -> Result<(ClientStream, Reply, Span)> {
        let (mut conn, connect) = if let Some(conn) = existing {
            (conn, None)
        } else {
            let start = Instant::now();
            let socket = TcpStream::connect(self.address).await?;
            socket.set_nodelay(true)?;
            let tls = self
                .trust
                .connect(ServerName::try_from("localhost")?, socket)
                .await?;
            (BufReader::new(tls), Some(start.elapsed()))
        };
        let start = Instant::now();
        let inbox = Envelope {
            correlation: Uuid::new_v4(),
            payload: call,
        };
        let request = serde_json::to_vec(&inbox)?;
        let header = format!(
            "POST /execution HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {}\r\nContent-Length: {}\r\n\r\n",
            self.token,
            request.len()
        );
        let encode = start.elapsed();
        let start = Instant::now();
        conn.write_all(header.as_bytes()).await?;
        conn.write_all(&request).await?;
        conn.flush().await?;
        let bytes = read_frame(&mut conn, "HTTP/1.1 200 OK", None)
            .await?
            .ok_or_else(|| anyhow::anyhow!("fixture peer disconnected"))?;
        let response = start.elapsed();
        let start = Instant::now();
        let reply: Envelope<Reply> = serde_json::from_slice(&bytes)?;
        ensure!(
            reply.correlation == inbox.correlation,
            "fixture correlation mismatch"
        );
        Ok((
            conn,
            reply.payload,
            Span {
                connect,
                encode,
                response,
                decode: start.elapsed(),
                request_bytes: request.len(),
                reply_bytes: bytes.len(),
            },
        ))
    }
}

impl Broker for LabClient {
    fn capabilities(&self) -> Capabilities {
        self.capabilities
    }
    fn session(&self) -> Session {
        Session::Available
    }
    async fn mutate(&self, request: Dispatch) -> Response {
        match self.exchange(Call::Mutate(request)).await {
            Some(Reply::Mutation(response)) => response,
            _ => Response::Unknown,
        }
    }
    async fn lookup(&self, request: Lookup) -> Option<Vec<Report>> {
        match self.exchange(Call::Lookup(request)).await {
            Some(Reply::History(history)) => history,
            _ => None,
        }
    }
    async fn account_report(&self, a: Account, l: Uuid) -> Option<AccountReport> {
        match self.exchange(Call::Account(a, l)).await {
            Some(Reply::Account(report)) => report,
            _ => None,
        }
    }
}

async fn serve(
    listener: TcpListener,
    tls: TlsAcceptor,
    token: Arc<str>,
    broker: Arc<SyntheticBroker>,
    events: broadcast::Sender<Report>,
) -> Result<()> {
    let mut children = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (socket, _) = accepted?;
                socket.set_nodelay(true)?;
                let (tls, token, broker, events) = (tls.clone(), token.clone(), broker.clone(), events.clone());
                children.spawn(async move {
                    let mut conn = BufReader::new(tls.accept(socket).await?);
                    while let Some(body) = read_frame(&mut conn,"POST /execution HTTP/1.1",Some(&token)).await? {
                        let request: Envelope<Call> = serde_json::from_slice(&body)?;
                        let payload = match request.payload {
                            Call::Mutate(command) => {
                                let response = broker.mutate(command).await;
                                match &response {
                                    Response::Unknown => break,
                                    Response::Reports(reports) => for r in reports.iter().rev() {
                                        let _ = events.send(r.clone());
                                    },
                                    _ => (),
                                }
                                Reply::Mutation(response)
                            }
                            Call::Lookup(request) => Reply::History(broker.lookup(request).await),
                            Call::Account(a,l) => Reply::Account(broker.account_report(a,l).await),
                        };
                        let body = serde_json::to_vec(&Envelope{correlation:request.correlation,payload})?;
                        let header = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",body.len());
                        conn.write_all(header.as_bytes()).await?;
                        conn.write_all(&body).await?;
                        conn.flush().await?;
                    }
                    Ok::<_,anyhow::Error>(())
                });
            }
            _ = children.join_next(), if !children.is_empty() => (),
        }
    }
}

#[allow(
    clippy::result_large_err,
    reason = "tungstenite owns the handshake rejection response"
)]
async fn stream_reports(
    listener: TcpListener,
    tls: TlsAcceptor,
    token: Arc<str>,
    mut events: broadcast::Receiver<Report>,
    account: Account,
) -> Result<()> {
    let (socket, _) = listener.accept().await?;
    let expected = format!("Bearer {token}");
    let mut stream = accept_hdr_async(
        tls.accept(socket).await?,
        move |request: &Request, response| {
            if request.uri().path() == "/updates"
                && request
                    .headers()
                    .get("authorization")
                    .is_some_and(|v| v == expected.as_str())
            {
                Ok(response)
            } else {
                Err(tokio_tungstenite::tungstenite::http::Response::builder()
                    .status(StatusCode::UNAUTHORIZED)
                    .body(None)
                    .unwrap())
            }
        },
    )
    .await?;
    let mut heartbeat = tokio::time::interval(Duration::from_millis(100));
    loop {
        tokio::select! {
            event = events.recv() => {
                let event=event?;
                if event.account==account {
                    stream.send(Message::Binary(serde_json::to_vec(&event)?.into())).await?;
                }
            }
            _ = heartbeat.tick() => stream.send(Message::Ping(Default::default())).await?,
            message = stream.next() => match message {
                None | Some(Ok(Message::Close(_))) => break,
                Some(Ok(Message::Ping(_))) => stream.flush().await?,
                Some(Err(error)) => return Err(error.into()),
                _ => (),
            }
        }
    }
    Ok(())
}

async fn open_updates(
    tls: &TlsAcceptor,
    trust: &TlsConnector,
    token: &Arc<str>,
    events: &broadcast::Sender<Report>,
    account: Account,
) -> Result<(EventStream, tokio::task::JoinHandle<Result<()>>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let publisher = tokio::spawn(stream_reports(
        listener,
        tls.clone(),
        token.clone(),
        events.subscribe(),
        account,
    ));
    let socket = trust
        .connect(
            ServerName::try_from("localhost")?,
            TcpStream::connect(address).await?,
        )
        .await?;
    let mut request =
        format!("wss://localhost:{}/updates", address.port()).into_client_request()?;
    request
        .headers_mut()
        .insert("authorization", format!("Bearer {token}").parse()?);
    let (stream, _) = client_async(request, socket).await?;
    Ok((stream, publisher))
}

async fn read_update(stream: &mut EventStream) -> Result<Report> {
    loop {
        match stream.next().await.transpose()? {
            Some(Message::Binary(bytes)) => return Ok(serde_json::from_slice(&bytes)?),
            Some(Message::Ping(_)) => stream.flush().await?,
            Some(_) => (),
            None => bail!("loopback event stream closed"),
        }
    }
}

pub(super) async fn evaluate(
    admin: &PgPool,
    mock: &PgPool,
    instrument: Uuid,
    listing: Uuid,
    route: Route,
) {
    tokio::time::timeout(
        Duration::from_secs(45),
        evaluate_inner(admin, mock, instrument, listing, route),
    )
    .await
    .unwrap()
    .unwrap();
}

async fn evaluate_inner(
    admin: &PgPool,
    mock: &PgPool,
    instrument: Uuid,
    listing: Uuid,
    route: Route,
) -> Result<()> {
    println!("EXECUTION_BENCH_PROCESS pid={}", std::process::id());
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    let tls = TlsAcceptor::from(crate::gateway::transport::configure_server(
        vec![cert.cert.der().clone()],
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der())),
    )?);
    let trust = TlsConnector::from(crate::gateway::transport::trust(vec![
        cert.cert.der().clone(),
    ])?);
    let token: Arc<str> = Uuid::new_v4().simple().to_string().into();
    let broker = Arc::new(SyntheticBroker::new(pool(broker_options()).await, true));
    let (events, _) = broadcast::channel(64);
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let address = socket.local_addr()?;
    let server = tokio::spawn(serve(
        socket,
        tls.clone(),
        token.clone(),
        broker.clone(),
        events.clone(),
    ));
    let catalog = Arc::new(CatalogStore::new(Limits::default(), vec![route.provider]));
    let mut reader =
        PgConnection::connect_with(&options(EXECUTION_URL).username("parity_test_app")).await?;
    catalog.refresh(&mut reader).await?;
    for warm in [false, true] {
        let (account, actor) = add_account(
            admin,
            if warm { 481 } else { 480 },
            listing,
            route.provider.provider,
        )
        .await;
        let client = LabClient {
            address,
            trust: trust.clone(),
            token: token.clone(),
            warm,
            connection: Mutex::new(None),
            spans: std::sync::Mutex::new(Vec::new()),
            capabilities: broker.capabilities(),
        };
        let engine = Engine::new(
            ExecutionStore::new(pool(execution_options()).await, catalog.clone(), route),
            client,
            operator(),
        );
        let (mut stream, publisher) = open_updates(&tls, &trust, &token, &events, account).await?;
        let mut own = Vec::new();
        let mut pushed = Vec::new();
        for _ in 0..24 {
            let receipt = engine
                .accept(actor, place(account, instrument, listing, Side::Buy))
                .await?;
            let start = Instant::now();
            ensure!(
                engine.work_once().await?.result == Step::Recorded,
                "loopback dispatch failed"
            );
            let report = read_update(&mut stream).await?;
            pushed.push(start.elapsed());
            ensure!(
                engine.receive(report).await?,
                "loopback report replay failed"
            );
            own.push(receipt.order);
        }
        stream.close(None).await?;
        publisher.abort();
        let aged = Instant::now();
        broker.script(Script {
            lose_response: true,
            ..Script::default()
        })?;
        let receipt = engine
            .accept(actor, place(account, instrument, listing, Side::Buy))
            .await?;
        ensure!(
            engine.work_once().await?.result == Step::Unknown,
            "lost response did not remain uncertain"
        );
        ensure!(
            engine.reconcile_next().await? == Some(true),
            "loopback reconnect could not reconcile"
        );
        let reconciled = aged.elapsed();
        ensure!(
            engine
                .store
                .projection(actor, account, receipt.order)
                .await?
                .status
                == Status::Registered,
            "reconciled terms missing"
        );
        let reads = futures_util::future::join_all(
            own.iter()
                .take(8)
                .map(|order| engine.broker_order_history(actor, account, *order)),
        )
        .await;
        ensure!(
            reads
                .into_iter()
                .all(|history| history.is_ok_and(|reports| reports.len() == 1)),
            "history mismatch"
        );
        {
            let spans = engine.broker.spans.lock().unwrap();
            let micros = |values: Vec<Duration>| {
                let mut values: Vec<_> = values.iter().map(|v| v.as_micros() as u64).collect();
                values.sort_unstable();
                let q = |p: usize| {
                    values
                        .get((values.len() * p).div_ceil(100).saturating_sub(1))
                        .copied()
                };
                serde_json::json!({"n":values.len(),"p50_us":q(50),"p95_us":q(95),"p99_us":q(99),"max_us":values.last()})
            };
            println!(
                "EXECUTION_PROTOCOL {}",
                serde_json::json!({
                    "warm":warm,"completed_mutations":25,"successful_replies":spans.len(),
                    "tls_connect":micros(spans.iter().filter_map(|s|s.connect).collect()),
                    "encode":micros(spans.iter().map(|s|s.encode).collect()),
                    "response":micros(spans.iter().map(|s|s.response).collect()),
                    "decode":micros(spans.iter().map(|s|s.decode).collect()),
                    "ws_dispatch_to_receive":micros(pushed),
                    "lost_response_and_reconciliation_us":reconciled.as_micros() as u64,
                    "request_bytes_total":spans.iter().map(|s|s.request_bytes).sum::<usize>(),
                    "reply_bytes_total":spans.iter().map(|s|s.reply_bytes).sum::<usize>(),
                })
            );
        }
        let projection = engine
            .store
            .projection(actor, account, receipt.order)
            .await?;
        let id = projection
            .broker_order
            .ok_or_else(|| anyhow::anyhow!("missing recovered broker order"))?;
        let missed = broker.venue_accept(account, id, Utc::now()).await?;
        let (mut stream, publisher) = open_updates(&tls, &trust, &token, &events, account).await?;
        let fill = broker.fill(account, id, 5, 10000, Utc::now()).await?;
        events.send(fill.clone())?;
        ensure!(
            read_update(&mut stream).await? == fill,
            "replacement event stream did not deliver the exact fill"
        );
        engine.receive(fill).await?;
        ensure!(
            engine
                .store
                .projection(actor, account, receipt.order)
                .await?
                .quality
                == Quality::Incomplete,
            "missed report was not exposed"
        );
        let started = Instant::now();
        ensure!(
            engine.recover_report_gap().await? == Some(true),
            "missed update not recovered by read"
        );
        let recovered = engine
            .store
            .projection(actor, account, receipt.order)
            .await?;
        ensure!(
            recovered.filled == 5
                && recovered.venue_order == missed.venue_order
                && recovered.status == Status::Partial,
            "recovered broker state differs"
        );
        stream.close(None).await?;
        publisher.abort();
        println!(
            "EXECUTION_PROTOCOL_RECOVERY warm={warm} missed_reports=1 gap_lookup_and_projection_us={}",
            started.elapsed().as_micros()
        );
    }
    server.abort();
    check_financial_oracle(admin, mock).await;
    Ok(())
}
