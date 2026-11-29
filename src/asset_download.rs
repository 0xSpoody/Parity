use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use anyhow::{Result, bail, ensure};
use reqwest::{
    Client, StatusCode, Url,
    dns::{Addrs, Name, Resolve, Resolving},
    header,
};
use tokio::{
    sync::{Mutex, Semaphore},
    time::{Instant, sleep, sleep_until},
};

use parity_db::assets::MAX_INPUT;

#[derive(Debug)]
struct PublicDns;

fn public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            !matches!(
                (a, b, c),
                (0 | 10 | 127 | 224..=255, _, _)
                    | (100, 64..=127, _)
                    | (169, 254, _)
                    | (172, 16..=31, _)
                    | (192, 0, 0 | 2)
                    | (192, 168, _)
                    | (198, 18 | 19, _)
                    | (198, 51, 100)
                    | (203, 0, 113)
            ) && ip != Ipv4Addr::BROADCAST
        }
        IpAddr::V6(ip) => {
            let segments = ip.segments();
            // Only currently allocated global unicast space. Exclude special allocation blocks.
            (0x2000..=0x3fff).contains(&segments[0])
                && segments[0] != 0x2002
                && segments[0] != 0x3fff
                && !(segments[0] == 0x2001 && (segments[1] <= 0x1ff || segments[1] == 0xdb8))
        }
    }
}

impl Resolve for PublicDns {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let addresses: Vec<SocketAddr> = tokio::net::lookup_host((name.as_str(), 443))
                .await?
                .collect();
            if addresses.is_empty()
                || addresses.len() > 32
                || addresses.iter().any(|addr| !public(addr.ip()))
            {
                return Err(std::io::Error::other(
                    "logo provider DNS must resolve to public addresses only",
                )
                .into());
            }
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}

struct Origin {
    requests: Semaphore,
    next: Mutex<Instant>,
}

pub struct Download {
    client: Client,
    providers: HashMap<String, Origin>,
    hosts: HashMap<String, Origin>,
}

pub struct Bytes {
    pub body: Vec<u8>,
    pub etag: Option<String>,
    pub modified: Option<String>,
}

impl Download {
    pub fn new(allowed: &[String]) -> Result<Self> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        ensure!(allowed.len() <= 128, "too many asset origins");
        let mut hosts = HashMap::new();
        let mut providers = HashMap::new();
        for value in allowed {
            let (provider, host) = value
                .split_once('=')
                .ok_or_else(|| anyhow::anyhow!("expected provider=host"))?;
            ensure!(
                !provider.is_empty()
                    && host.len() <= 253
                    && host.contains('.')
                    && host.bytes().all(|b| b.is_ascii_lowercase()
                        || b.is_ascii_digit()
                        || b == b'.'
                        || b == b'-')
                    && host.parse::<IpAddr>().is_err(),
                "invalid allowed origin"
            );
            let origin = || Origin {
                requests: Semaphore::new(2),
                next: Mutex::new(Instant::now()),
            };
            hosts.insert(value.clone(), origin());
            providers.entry(provider.to_owned()).or_insert_with(origin);
        }
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .dns_resolver(Arc::new(PublicDns))
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(8))
            .pool_max_idle_per_host(2)
            .pool_idle_timeout(Duration::from_secs(15))
            .user_agent("ParityArtwork/1 (reviewed asset retrieval)")
            .build()?;
        Ok(Self {
            client,
            providers,
            hosts,
        })
    }

    pub async fn get(
        &self,
        provider: &str,
        source: &str,
        etag: Option<&str>,
        modified: Option<&str>,
    ) -> Result<Option<Bytes>> {
        let url = Url::parse(source)?;
        let host = url
            .host_str()
            .ok_or_else(|| anyhow::anyhow!("logo origin must be a DNS host"))?;
        ensure!(
            url.scheme() == "https"
                && url.port().is_none()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none(),
            "invalid logo HTTPS source"
        );
        let host = self
            .hosts
            .get(&format!("{provider}={host}"))
            .ok_or_else(|| anyhow::anyhow!("unapproved logo origin"))?;
        let origin = &self.providers[provider];
        let _provider = origin.requests.acquire().await?;
        let _host = host.requests.acquire().await?;
        for attempt in 0..3 {
            for limit in [origin, host] {
                let mut next = limit.next.lock().await;
                sleep_until(*next).await;
                *next = Instant::now() + Duration::from_millis(250);
            }
            let mut request = self.client.get(url.clone());
            if let Some(etag) = etag {
                request = request.header(header::IF_NONE_MATCH, etag);
            }
            if let Some(modified) = modified {
                request = request.header(header::IF_MODIFIED_SINCE, modified);
            }
            match request.send().await {
                Ok(response) if response.status() == StatusCode::NOT_MODIFIED => {
                    ensure!(
                        etag.is_some() || modified.is_some(),
                        "unsolicited conditional response"
                    );
                    return Ok(None);
                }
                Ok(mut response) if response.status() == StatusCode::OK => {
                    let known = response.content_length().unwrap_or(0);
                    ensure!(known <= MAX_INPUT as u64, "oversized logo response");
                    let header_text = |key| {
                        response
                            .headers()
                            .get(key)
                            .and_then(|value| value.to_str().ok())
                            .filter(|value| value.len() <= 512)
                            .map(str::to_owned)
                    };
                    let (etag, modified) = (
                        header_text(header::ETAG),
                        header_text(header::LAST_MODIFIED),
                    );
                    let mut body = Vec::with_capacity(known as usize);
                    while let Some(chunk) = response.chunk().await? {
                        ensure!(
                            body.len() + chunk.len() <= MAX_INPUT,
                            "oversized logo response"
                        );
                        body.extend_from_slice(&chunk);
                    }
                    return Ok(Some(Bytes {
                        body,
                        etag,
                        modified,
                    }));
                }
                Ok(response)
                    if response.status().is_server_error()
                        || response.status() == StatusCode::TOO_MANY_REQUESTS =>
                {
                    let requested = response
                        .headers()
                        .get(header::RETRY_AFTER)
                        .and_then(|value| value.to_str().ok())
                        .and_then(|value| value.parse::<u64>().ok())
                        .unwrap_or(0);
                    ensure!(requested <= 8, "provider asked to defer this job");
                    if requested > 0 {
                        sleep(Duration::from_secs(requested)).await;
                    }
                }
                Ok(response) => bail!(
                    "logo HTTP status {} (redirects disabled)",
                    response.status()
                ),
                Err(error) if error.is_timeout() || error.is_connect() => (),
                Err(error) => return Err(error.without_url().into()),
            }
            let jitter = u64::from(uuid::Uuid::new_v4().as_bytes()[0]);
            sleep(Duration::from_millis((200 << attempt) + jitter)).await;
        }
        bail!("asset download retry budget exhausted")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permitted_addresses_exclude_local_and_special_ranges() {
        for address in [
            "127.0.0.1",
            "169.254.169.254",
            "10.0.0.1",
            "100.64.0.5",
            "192.168.1.1",
            "224.1.2.3",
            "::1",
            "fc00::1",
            "::ffff:127.0.0.1",
            "2001:db8::51",
            "2002:7f00:1::",
        ] {
            assert!(!public(address.parse().unwrap()), "accepted {address}");
        }
        for address in ["8.8.8.8", "2606:4700::1111"] {
            assert!(public(address.parse().unwrap()));
        }
    }
}
