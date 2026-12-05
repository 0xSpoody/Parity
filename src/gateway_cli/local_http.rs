use anyhow::{Result, ensure};
use axum::{
    Router,
    extract::Request,
    http::StatusCode,
    middleware::{self, Next},
};
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::Semaphore, task::JoinSet, time::timeout};

pub(super) fn private_http(router: Router) -> Router {
    router.layer(middleware::from_fn(
        |request: Request, next: Next| async move {
            let headers = request.headers();
            let acceptable = headers
                .get("host")
                .and_then(|v| v.to_str().ok())
                .is_some_and(parity_db::gateway::transport::local_host);
            if !acceptable
                || headers.contains_key("origin")
                || headers.get("sec-fetch-site").is_some()
                || request.uri().authority().is_some()
            {
                return axum::response::IntoResponse::into_response(StatusCode::FORBIDDEN);
            }
            next.run(request).await
        },
    ))
}

pub(super) async fn serve(
    router: Router,
    listener: TcpListener,
    tls: Arc<rustls::ServerConfig>,
    stop: Option<PathBuf>,
) -> Result<()> {
    let shutdown = async move {
        let check = async {
            let Some(path) = stop else {
                std::future::pending::<()>().await;
                return;
            };
            loop {
                if tokio::fs::try_exists(&path).await.unwrap_or(false) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        };
        tokio::select! { _ = tokio::signal::ctrl_c() => (), _ = check => () }
    };
    serve_until(router, listener, tls, shutdown).await
}

pub(super) async fn serve_until(
    router: Router,
    listener: TcpListener,
    tls: Arc<rustls::ServerConfig>,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    ensure!(
        listener.local_addr()?.ip().is_loopback(),
        "loopback listener required"
    );
    let router = private_http(router);
    let acceptor = tokio_rustls::TlsAcceptor::from(tls);
    let permits = Arc::new(Semaphore::new(64));
    let mut tasks = JoinSet::new();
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
                    let Ok(Ok(tls)) = timeout(Duration::from_secs(5), acceptor.accept(tcp)).await else { return; };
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
