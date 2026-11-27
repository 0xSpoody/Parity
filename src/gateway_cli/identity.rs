use anyhow::{Context, Result, ensure};
use axum::Router;
use clap::Args as Arguments;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use parity_db::{
    gateway,
    identity::{self, Identity, Keyring, Passwords, Policy, google::Google, http::Api},
};
use sqlx::{Connection, PgConnection, postgres::PgPoolOptions};
use std::{net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::Semaphore, task::JoinSet, time::timeout};
use zeroize::{Zeroize, Zeroizing};

#[derive(Arguments)]
pub struct Args {
    #[arg(long, default_value = "127.0.0.1:8794")]
    pub(super) listen: SocketAddr,
    #[arg(long)]
    cert: PathBuf,
    #[arg(long)]
    key: PathBuf,
    #[arg(long)]
    password_blocklist: PathBuf,
    #[arg(long, default_value_t = 2)]
    password_workers: usize,
    #[arg(long, default_value_t = 300)]
    access_seconds: i32,
    #[arg(long, default_value_t = 604_800)]
    idle_seconds: i32,
    #[arg(long, default_value_t = 2_592_000)]
    absolute_seconds: i32,
    #[arg(long)]
    hybrid_tls: bool,
    #[arg(long)]
    pub(super) tls_diagnostics: bool,
}

fn keyring() -> Result<Keyring> {
    let setting = Zeroizing::new(
        std::env::var("PARITY_IDENTITY_KEYS")
            .context("missing identity encryption key configuration")?,
    );
    let mut keys = Zeroizing::new(Vec::new());
    for pair in setting.split(',') {
        let (version, material) = pair
            .split_once(':')
            .context("invalid encryption key configuration")?;
        let mut raw = Zeroizing::new([0; 32]);
        hex::decode_to_slice(material, raw.as_mut())
            .map_err(|_| anyhow::anyhow!("invalid encryption key encoding"))?;
        keys.push((
            version
                .parse::<u32>()
                .context("invalid encryption key version")?,
            *raw,
        ));
    }
    let active = keys.first().context("missing active encryption key")?.0;
    let result = Keyring::new(active, keys.iter().copied());
    keys.zeroize();
    Ok(result?)
}

pub async fn migrate() -> Result<()> {
    let url = Zeroizing::new(
        std::env::var("PARITY_IDENTITY_MIGRATION_URL")
            .context("missing isolated identity migration connection")?,
    );
    let mut conn = PgConnection::connect(&url)
        .await
        .map_err(identity::Error::from)?;
    identity::migrate_isolated(&mut conn).await
}

pub(super) struct Runtime {
    pub identity: Arc<Identity>,
    pub router: Router,
    pub tls: Arc<rustls::ServerConfig>,
}

pub(super) fn maintenance(identity: Arc<Identity>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticks = tokio::time::interval(Duration::from_secs(60));
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticks.tick().await;
            if identity.prune_ephemeral().await.is_err() {
                log::warn!("identity ephemeral maintenance unavailable");
            }
        }
    })
}

pub(super) async fn configure(args: &Args) -> Result<Runtime> {
    ensure!(
        args.listen.ip().is_loopback(),
        "identity pilot requires a loopback listener"
    );
    let url = Zeroizing::new(
        std::env::var("PARITY_IDENTITY_DATABASE_URL")
            .context("missing restricted identity database connection")?,
    );
    let db = PgPoolOptions::new()
        .max_connections(16)
        .acquire_timeout(Duration::from_secs(3))
        .connect(&url)
        .await
        .map_err(identity::Error::from)?;
    let restricted: bool = sqlx::query_scalar(
        "SELECT pg_has_role(current_user, 'parity_identity', 'USAGE')
           AND NOT pg_has_role(current_user, 'parity_identity_delivery', 'USAGE')
           AND NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls)
         FROM pg_roles WHERE rolname=current_user",
    )
    .fetch_one(&db)
    .await
    .map_err(identity::Error::from)?;
    ensure!(
        restricted,
        "identity listener requires its restricted runtime role"
    );
    ensure!(
        std::fs::metadata(&args.password_blocklist)?.len() <= 32 * 1024 * 1024,
        "password blocklist exceeds configured bound"
    );
    let list = std::fs::read_to_string(&args.password_blocklist)?;
    ensure!(
        list.lines().any(|line| !line.trim().is_empty()),
        "password blocklist is empty"
    );
    let policy = Policy {
        access_seconds: args.access_seconds,
        idle_seconds: args.idle_seconds,
        absolute_seconds: args.absolute_seconds,
    };
    let identity = Arc::new(Identity::new(
        db,
        keyring()?,
        Passwords::new(args.password_workers, &list)?,
        policy,
    )?);
    let google = std::env::var("PARITY_GOOGLE_WEB_CLIENT_ID")
        .ok()
        .map(|web| {
            let clients = std::env::var("PARITY_GOOGLE_ANDROID_CLIENT_IDS").unwrap_or_default();
            Google::new(
                web,
                clients
                    .split(',')
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned),
            )
        })
        .transpose()?;
    let tls = if args.hybrid_tls {
        hybrid(&args.cert, &args.key)?
    } else {
        gateway::transport::server_tls(&args.cert, &args.key)?
    };
    Ok(Runtime {
        router: Api::new(identity.clone(), google).router(),
        identity,
        tls,
    })
}

pub async fn run(args: Args) -> Result<()> {
    let runtime = configure(&args).await?;
    let listener = TcpListener::bind(args.listen).await?;
    println!(
        "Parity identity pilot listening on {}",
        listener.local_addr()?
    );
    let cleanup = maintenance(runtime.identity);
    let result = serve(runtime.router, listener, runtime.tls, args.tls_diagnostics).await;
    cleanup.abort();
    result
}

async fn serve(
    router: Router,
    listener: TcpListener,
    tls: Arc<rustls::ServerConfig>,
    diagnostics: bool,
) -> Result<()> {
    let acceptor = tokio_rustls::TlsAcceptor::from(tls);
    let permits = Arc::new(Semaphore::new(64));
    let mut tasks = JoinSet::new();
    let shutdown = tokio::signal::ctrl_c();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            _ = tasks.join_next(), if !tasks.is_empty() => (),
            accepted = listener.accept() => {
                let (tcp, peer) = accepted?;
                let Ok(permit) = permits.clone().try_acquire_owned() else { continue; };
                let acceptor = acceptor.clone();
                let router = router.clone().layer(axum::Extension(peer));
                tasks.spawn(async move {
                    let _permit = permit;
                    let started = std::time::Instant::now();
                    let Ok(Ok(tls)) = timeout(Duration::from_secs(5), acceptor.accept(tcp)).await else { return; };
                    if diagnostics {
                        let (_, connection) = tls.get_ref();
                        println!("tls protocol={:?} group={:?} server_handshake_us={}", connection.protocol_version(),
                            connection.negotiated_key_exchange_group().map(|group| group.name()),
                            started.elapsed().as_micros());
                    }
                    let connection = hyper::server::conn::http1::Builder::new()
                        .timer(TokioTimer::new()).header_read_timeout(Duration::from_secs(5))
                        .max_headers(24).max_buf_size(8192)
                        .serve_connection(TokioIo::new(tls), TowerToHyperService::new(router)).with_upgrades();
                    tokio::pin!(connection);
                    tokio::select! {
                        _ = &mut connection => (),
                        _ = tokio::time::sleep(Duration::from_secs(30)) => {
                            connection.as_mut().graceful_shutdown();
                            let _ = timeout(Duration::from_secs(10), &mut connection).await;
                        }
                    }
                });
            }
        }
    }
    tasks.shutdown().await;
    Ok(())
}

#[cfg(feature = "identity-hybrid-tls")]
fn hybrid(cert: &std::path::Path, key: &std::path::Path) -> Result<Arc<rustls::ServerConfig>> {
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
    let chain = CertificateDer::pem_file_iter(cert)?.collect::<std::result::Result<Vec<_>, _>>()?;
    configure_hybrid(chain, PrivateKeyDer::from_pem_file(key)?)
}

#[cfg(feature = "identity-hybrid-tls")]
fn configure_hybrid(
    chain: Vec<rustls::pki_types::CertificateDer<'static>>,
    key: rustls::pki_types::PrivateKeyDer<'static>,
) -> Result<Arc<rustls::ServerConfig>> {
    use rustls::crypto::aws_lc_rs;
    let mut provider = aws_lc_rs::default_provider();
    provider.kx_groups = vec![
        aws_lc_rs::kx_group::X25519MLKEM768,
        aws_lc_rs::kx_group::X25519,
        aws_lc_rs::kx_group::SECP256R1,
    ];
    Ok(Arc::new(
        rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_no_client_auth()
            .with_single_cert(chain, key)?,
    ))
}

#[cfg(not(feature = "identity-hybrid-tls"))]
fn hybrid(_: &std::path::Path, _: &std::path::Path) -> Result<Arc<rustls::ServerConfig>> {
    anyhow::bail!("rebuild with --features identity-hybrid-tls")
}

#[cfg(all(test, feature = "identity-hybrid-tls"))]
mod tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use rustls::{
        ClientConfig, NamedGroup, RootCertStore,
        crypto::{aws_lc_rs, ring},
        pki_types::ServerName,
    };
    use tokio_tungstenite::{accept_async, client_async, tungstenite::Message};

    #[tokio::test]
    async fn negotiated_hybrid_and_classical_websocket() -> Result<()> {
        let material = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])?;
        let server = configure_hybrid(
            vec![material.cert.der().clone()],
            rustls::pki_types::PrivateKeyDer::Pkcs8(material.signing_key.serialize_der().into()),
        )?;
        let mut hybrid_client = aws_lc_rs::default_provider();
        hybrid_client.kx_groups = vec![
            aws_lc_rs::kx_group::X25519MLKEM768,
            aws_lc_rs::kx_group::X25519,
        ];
        for (provider, expected) in [
            (hybrid_client, NamedGroup::X25519MLKEM768),
            (ring::default_provider(), NamedGroup::X25519),
        ] {
            let listen = TcpListener::bind("127.0.0.1:0").await?;
            let address = listen.local_addr()?;
            let acceptor = tokio_rustls::TlsAcceptor::from(server.clone());
            let received = tokio::spawn(async move {
                let (tcp, _) = listen.accept().await?;
                let tls = acceptor.accept(tcp).await?;
                assert_eq!(
                    tls.get_ref()
                        .1
                        .negotiated_key_exchange_group()
                        .unwrap()
                        .name(),
                    expected
                );
                let mut socket = accept_async(tls).await?;
                let message = socket.next().await.context("WebSocket frame")??;
                socket.send(message).await?;
                Ok::<_, anyhow::Error>(())
            });
            let mut roots = RootCertStore::empty();
            roots.add(material.cert.der().clone())?;
            let client = ClientConfig::builder_with_provider(Arc::new(provider))
                .with_protocol_versions(&[&rustls::version::TLS13])?
                .with_root_certificates(roots)
                .with_no_client_auth();
            let start = std::time::Instant::now();
            let tls = tokio_rustls::TlsConnector::from(Arc::new(client))
                .connect(
                    ServerName::try_from("localhost")?,
                    tokio::net::TcpStream::connect(address).await?,
                )
                .await?;
            assert_eq!(
                tls.get_ref()
                    .1
                    .negotiated_key_exchange_group()
                    .unwrap()
                    .name(),
                expected
            );
            println!(
                "tls transport=websocket negotiated={expected:?} handshake_us={}",
                start.elapsed().as_micros()
            );
            let (mut socket, _) =
                client_async(format!("wss://localhost:{}/probe", address.port()), tls).await?;
            let expected = Message::Binary(b"parity-tls-check".to_vec().into());
            socket.send(expected.clone()).await?;
            assert_eq!(socket.next().await.context("echo frame")??, expected);
            received.await??;
        }
        Ok(())
    }
}
