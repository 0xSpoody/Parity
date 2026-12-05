use std::{
    net::SocketAddr,
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{Error, Message, error::ProtocolError, protocol::WebSocketConfig},
};

use super::{
    Mode, Segment, TextControl, decode_text,
    protocol::{MAX_BINARY, MAX_PACKETS, MAX_TEXT},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FeedError {
    RuntimeInput,
    Permission,
    Authentication,
    RateLimited,
    ProviderError,
    Timeout,
    Disconnected,
    Protocol,
    Catalog,
    Limit,
}

use serde::Serialize;

impl std::fmt::Display for FeedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for FeedError {}

pub(super) type Result<T> = std::result::Result<T, FeedError>;

// Deliberately discard upstream error content, HTTP body and request/URI.
fn redacted(err: Error) -> FeedError {
    match err {
        Error::Http(response) => match response.status().as_u16() {
            401 => FeedError::Authentication,
            403 => FeedError::Permission,
            429 => FeedError::RateLimited,
            _ => FeedError::Disconnected,
        },
        Error::Protocol(ProtocolError::ResetWithoutClosingHandshake) => FeedError::Disconnected,
        Error::Protocol(_) | Error::Utf8(_) | Error::Capacity(_) => FeedError::Protocol,
        _ => FeedError::Disconnected,
    }
}

pub enum SocketEvent {
    Binary {
        bytes: tokio_tungstenite::tungstenite::Bytes,
        utc: DateTime<Utc>,
        received: Instant,
    },
    Heartbeat,
    Text(TextControl),
    Closed,
}

pub struct Socket {
    wire: WebSocketStream<MaybeTlsStream<TcpStream>>,
    deadline: Duration,
}

impl Socket {
    /// Fixture-only endpoint. The native endpoint is fixed and private.
    pub async fn loopback(address: SocketAddr, deadline: Duration) -> Result<Self> {
        if !address.ip().is_loopback() || address.port() == 0 {
            return Err(FeedError::Permission);
        }
        Self::dial(&format!("ws://{address}/"), deadline).await
    }
    pub(super) async fn native(credentials: &Credentials, deadline: Duration) -> Result<Self> {
        // Tungstenite traces its HTTP upgrade request. Native use requires
        // redacted aggregate diagnostics for the entire lifetime of the socket.
        if log::max_level() > log::LevelFilter::Info {
            return Err(FeedError::RuntimeInput);
        }
        let endpoint = format!(
            "wss://ws.kite.trade/?api_key={}&access_token={}",
            credentials.api_key, credentials.access_token
        );
        Self::dial(&endpoint, deadline).await
    }
    async fn dial(endpoint: &str, deadline: Duration) -> Result<Self> {
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_BINARY))
            .max_frame_size(Some(MAX_BINARY))
            .read_buffer_size(16 * 1024)
            .write_buffer_size(0)
            .max_write_buffer_size(MAX_BINARY);
        let (wire, _) = timeout(
            deadline,
            connect_async_with_config(endpoint, Some(config), true),
        )
        .await
        .map_err(|_| FeedError::Timeout)?
        .map_err(redacted)?;
        Ok(Self { wire, deadline })
    }
    pub async fn subscribe(&mut self, tokens: &[u32]) -> Result<()> {
        self.send("subscribe", None, tokens).await
    }
    pub async fn unsubscribe(&mut self, tokens: &[u32]) -> Result<()> {
        self.send("unsubscribe", None, tokens).await
    }
    pub async fn set_mode(&mut self, mode: Mode, tokens: &[u32]) -> Result<()> {
        self.send("mode", Some(mode), tokens).await
    }
    async fn send(&mut self, action: &str, mode: Option<Mode>, tokens: &[u32]) -> Result<()> {
        if tokens.is_empty() || tokens.len() > MAX_PACKETS || tokens.contains(&0) {
            return Err(FeedError::Limit);
        }
        if tokens
            .iter()
            .any(|&token| Segment::from_token(token).is_err())
        {
            return Err(FeedError::Protocol);
        }
        let value = match mode {
            Some(mode) => json!([mode, tokens]),
            None => json!(tokens),
        };
        let message = Message::Text(json!({"a": action, "v": value}).to_string().into());
        timeout(self.deadline, self.wire.send(message))
            .await
            .map_err(|_| FeedError::Timeout)?
            .map_err(redacted)
    }
    pub async fn receive(&mut self) -> Result<SocketEvent> {
        let Some(next) = timeout(self.deadline, self.wire.next())
            .await
            .map_err(|_| FeedError::Timeout)?
        else {
            return Ok(SocketEvent::Closed);
        };
        let message = next.map_err(redacted)?;
        match message {
            Message::Binary(bytes) => Ok(SocketEvent::Binary {
                bytes,
                utc: Utc::now(),
                received: Instant::now(),
            }),
            Message::Ping(_) => {
                // Tungstenite queues the matching Pong during read.
                timeout(self.deadline, self.wire.flush())
                    .await
                    .map_err(|_| FeedError::Timeout)?
                    .map_err(redacted)?;
                Ok(SocketEvent::Heartbeat)
            }
            Message::Pong(_) => Ok(SocketEvent::Heartbeat),
            Message::Text(text) if text.len() <= MAX_TEXT => decode_text(text.as_str())
                .map(SocketEvent::Text)
                .map_err(|_| FeedError::Protocol),
            Message::Close(_) => {
                let _ = timeout(self.deadline, self.wire.flush()).await;
                Ok(SocketEvent::Closed)
            }
            _ => Err(FeedError::Protocol),
        }
    }
    pub async fn close(mut self) {
        let _ = timeout(
            self.deadline.min(Duration::from_secs(1)),
            self.wire.close(None),
        )
        .await;
    }
}

pub(super) struct Credentials {
    api_key: String,
    access_token: String,
}

impl Credentials {
    pub(super) fn from_runtime() -> Result<Self> {
        fn get(name: &str) -> Result<String> {
            let value = std::env::var(name).map_err(|_| FeedError::RuntimeInput)?;
            if value.is_empty()
                || value.len() > 256
                || !value.bytes().all(|byte| {
                    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~')
                })
            {
                return Err(FeedError::RuntimeInput);
            }
            Ok(value)
        }
        Ok(Self {
            api_key: get("PARITY_KITE_API_KEY")?,
            access_token: get("PARITY_KITE_ACCESS_TOKEN")?,
        })
    }
}
