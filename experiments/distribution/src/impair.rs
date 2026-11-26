use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Result, ensure};
use clap::Args;
use serde_json::json;
use tokio::{net::UdpSocket, sync::Semaphore, task::JoinHandle};

#[derive(Args, Clone, Copy, Default)]
pub struct Impairment {
    #[arg(long, default_value_t = 0)]
    one_way_ms: u64,
    #[arg(long, default_value_t = 0)]
    jitter_ms: u64,
    #[arg(long, default_value_t = 0)]
    loss_permille: u64,
}

pub struct Relay {
    pub address: SocketAddr,
    task: JoinHandle<()>,
    passed: Arc<AtomicU64>,
    lost: Arc<AtomicU64>,
    overflow: Arc<AtomicU64>,
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Relay {
    pub async fn start(impair: Impairment, server: SocketAddr, quic: bool) -> Result<Option<Self>> {
        if impair.one_way_ms == 0 && impair.jitter_ms == 0 && impair.loss_permille == 0 {
            return Ok(None);
        }
        ensure!(
            quic && impair.one_way_ms <= 200
                && impair.jitter_ms <= 50
                && impair.loss_permille <= 1000,
            "impairment supports loopback QUIC only"
        );
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await?);
        let address = socket.local_addr()?;
        let passed = Arc::new(AtomicU64::new(0));
        let lost = Arc::new(AtomicU64::new(0));
        let overflow = Arc::new(AtomicU64::new(0));
        let counters = (
            Arc::clone(&passed),
            Arc::clone(&lost),
            Arc::clone(&overflow),
        );
        let task = tokio::spawn(async move {
            let mut buffer = vec![0; 65536];
            let mut client = None;
            let mut random = 0x853c49e6748fea9b_u64;
            let slots = Arc::new(Semaphore::new(4096));
            let mut pending = tokio::task::JoinSet::new();
            while let Ok((length, source)) = socket.recv_from(&mut buffer).await {
                while pending.try_join_next().is_some() {}
                let target = if source == server {
                    let Some(target) = client else { continue };
                    target
                } else {
                    if client.is_some_and(|known| known != source) {
                        continue;
                    }
                    client = Some(source);
                    server
                };
                random ^= random << 13;
                random ^= random >> 7;
                random ^= random << 17;
                if random % 1000 < impair.loss_permille {
                    counters.1.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                let delay = impair.one_way_ms + (random >> 32) % (impair.jitter_ms + 1);
                if delay == 0 {
                    if socket.send_to(&buffer[..length], target).await.is_ok() {
                        counters.0.fetch_add(1, Ordering::Relaxed);
                    }
                    continue;
                }
                let Ok(slot) = Arc::clone(&slots).try_acquire_owned() else {
                    counters.2.fetch_add(1, Ordering::Relaxed);
                    continue;
                };
                let packet = buffer[..length].to_vec();
                let socket = Arc::clone(&socket);
                let sent = Arc::clone(&counters.0);
                pending.spawn(async move {
                    let _slot = slot;
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                    if socket.send_to(&packet, target).await.is_ok() {
                        sent.fetch_add(1, Ordering::Relaxed);
                    }
                });
            }
        });
        Ok(Some(Self {
            address,
            task,
            passed,
            lost,
            overflow,
        }))
    }

    pub fn report(&self) -> serde_json::Value {
        json!({"forwarded":self.passed.load(Ordering::Relaxed),
            "injected_drops":self.lost.load(Ordering::Relaxed),
            "queue_overflow":self.overflow.load(Ordering::Relaxed)})
    }
}
