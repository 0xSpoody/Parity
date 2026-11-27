use super::{Error, Identity, Result, crypto, google::Google};
use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use uuid::Uuid;

#[derive(Clone)]
pub struct Api {
    identity: Arc<Identity>,
    google: Option<Arc<Google>>,
    budgets: Arc<Mutex<Budgets>>,
}

impl Api {
    pub fn new(identity: Arc<Identity>, google: Option<Google>) -> Self {
        Self {
            identity,
            google: google.map(Arc::new),
            budgets: Arc::new(Mutex::new(Budgets::default())),
        }
    }

    pub fn router(self) -> Router {
        Router::new()
            .route("/v1/identity/{operation}", post(handle))
            .layer(DefaultBodyLimit::max(12 * 1024))
            .with_state(self)
    }

    fn permit(&self, scope: &str, key: &str, limit: u32) -> Result<()> {
        let key = crypto::hash(scope, key.as_bytes());
        self.budgets
            .lock()
            .map_err(|_| Error::Unavailable)?
            .take(key, limit)
    }
}

struct Budgets {
    start: Instant,
    buckets: HashMap<[u8; 32], u32>,
}

impl Default for Budgets {
    fn default() -> Self {
        Self {
            start: Instant::now(),
            buckets: HashMap::new(),
        }
    }
}

impl Budgets {
    fn take(&mut self, key: [u8; 32], limit: u32) -> Result<()> {
        if self.start.elapsed() >= Duration::from_secs(60) {
            self.start = Instant::now();
            self.buckets.clear();
        }
        if self.buckets.len() >= 8192 && !self.buckets.contains_key(&key) {
            return Err(Error::Throttled);
        }
        let count = self.buckets.entry(key).or_default();
        if *count >= limit {
            return Err(Error::Throttled);
        }
        *count += 1;
        Ok(())
    }
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct Input {
    email: String,
    password: String,
    challenge: String,
    code: String,
    device: String,
    name: String,
    target: Option<Uuid>,
    assertion: String,
    recovery: bool,
}

pub fn bearer(headers: &HeaderMap) -> Result<&str> {
    let mut auth = headers.get_all(header::AUTHORIZATION).iter();
    let token = auth
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .ok_or(Error::Denied)?;
    if auth.next().is_some() {
        return Err(Error::Denied);
    }
    Ok(token)
}

async fn handle(
    State(api): State<Api>,
    Extension(peer): Extension<SocketAddr>,
    Path(operation): Path<String>,
    headers: HeaderMap,
    payload: std::result::Result<Json<Input>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let response = match payload {
        Ok(Json(input)) => process(&api, peer, &operation, &headers, input).await,
        Err(_) => Err(Error::Invalid),
    };
    let mut response = match response {
        Ok(value) => Json(value).into_response(),
        Err(error) => {
            let (status, code) = match error {
                Error::Denied => (StatusCode::UNAUTHORIZED, "denied"),
                Error::Invalid => (StatusCode::BAD_REQUEST, "invalid"),
                Error::Throttled => (StatusCode::TOO_MANY_REQUESTS, "rate_limited"),
                Error::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "unavailable"),
            };
            (status, Json(json!({ "error": code }))).into_response()
        }
    };
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        header::HeaderValue::from_static("nosniff"),
    );
    response
}

async fn process(
    api: &Api,
    peer: SocketAddr,
    operation: &str,
    headers: &HeaderMap,
    input: Input,
) -> Result<Value> {
    let Input {
        email,
        password,
        challenge,
        code,
        device,
        name,
        target,
        assertion,
        recovery,
    } = input;
    let peer = peer.ip().to_canonical().to_string();
    api.permit("global", "", 1200)?;
    api.permit("network", &peer, 240)?;
    let service = &api.identity;
    let accepted = json!({ "accepted": true });
    let response = match operation {
        "register" | "reset" | "login" => {
            api.permit(operation, &peer, if operation == "login" { 40 } else { 20 })?;
            if let Ok(address) = super::flow::email_address(&email) {
                api.permit(
                    operation,
                    &address,
                    if operation == "login" { 8 } else { 3 },
                )?;
            }
            if operation == "login" {
                json!(service.login(&email, password).await?)
            } else {
                let start = tokio::time::Instant::now();
                let result = service.request_email(&email, operation == "reset").await;
                tokio::time::sleep_until(start + Duration::from_millis(150)).await;
                result?;
                accepted
            }
        }
        "verify" | "reset-confirm" => {
            api.permit(operation, &peer, 20)?;
            match service
                .verify_email(&challenge, password, operation == "reset-confirm")
                .await?
            {
                Some(primary) => json!(primary),
                None => accepted,
            }
        }
        "mfa-start" => {
            api.permit(operation, &peer, 40)?;
            json!(service.start_mfa(&challenge, recovery).await?)
        }
        "mfa-confirm" => {
            api.permit(operation, &peer, 40)?;
            json!(service.confirm_mfa(&challenge, &code, &device).await?)
        }
        "otp" => {
            api.permit(operation, &peer, 40)?;
            json!(service.finish_login(&challenge, &code, &device).await?)
        }
        "recover" => {
            api.permit(operation, &peer, 20)?;
            json!(service.recover(&challenge, &code).await?)
        }
        "refresh" => {
            api.permit(operation, &peer, 80)?;
            json!(service.refresh(&challenge).await?)
        }
        "google-nonce" | "google" | "google-link-nonce" | "google-link" => {
            api.permit(operation, &peer, 30)?;
            let google = api.google.as_ref().ok_or(Error::Unavailable)?;
            match operation {
                "google-nonce" => json!(service.google_nonce(None).await?),
                "google" => json!(service.google_login(google, &challenge, &assertion).await?),
                _ => {
                    let auth = service.authenticate(bearer(headers)?).await?;
                    api.permit(operation, &auth.user().to_string(), 5)?;
                    if operation == "google-link-nonce" {
                        json!(service.google_nonce(Some(auth)).await?)
                    } else {
                        service
                            .google_link(auth, google, &challenge, &assertion, &code)
                            .await?;
                        accepted
                    }
                }
            }
        }
        "status"
        | "devices"
        | "revoke-device"
        | "revoke-all"
        | "logout"
        | "recovery-regenerate"
        | "mfa-replace"
        | "google-unlink"
        | "watchlists"
        | "watchlist-create"
        | "watchlist-delete" => {
            let auth = service.authenticate(bearer(headers)?).await?;
            api.permit(
                operation,
                &auth.user().to_string(),
                match operation {
                    "status" | "devices" | "watchlists" => 60,
                    _ => 5,
                },
            )?;
            match operation {
                "status" => json!(service.security_status(auth).await?),
                "devices" => json!({ "devices": service.devices(auth).await? }),
                "watchlists" => json!({ "watchlists": service.watchlists(auth).await? }),
                "watchlist-create" => json!(service.create_watchlist(auth, &name).await?),
                "watchlist-delete" => {
                    service
                        .delete_watchlist(auth, target.ok_or(Error::Invalid)?)
                        .await?;
                    accepted
                }
                "revoke-device" => {
                    service
                        .revoke(auth, Some(target.ok_or(Error::Invalid)?))
                        .await?;
                    accepted
                }
                "revoke-all" | "logout" => {
                    service
                        .revoke(auth, (operation == "logout").then_some(auth.session))
                        .await?;
                    accepted
                }
                "recovery-regenerate" => {
                    json!({ "recovery_codes": service.regenerate(auth, &code).await? })
                }
                "mfa-replace" => json!(service.replace(auth, &code).await?),
                _ => {
                    service.google_unlink(auth, &code).await?;
                    accepted
                }
            }
        }
        _ => return Err(Error::Invalid),
    };
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_are_scoped_and_expire() {
        let mut budgets = Budgets::default();
        assert!(budgets.take([1; 32], 1).is_ok());
        assert_eq!(budgets.take([1; 32], 1), Err(Error::Throttled));
        assert!(budgets.take([2; 32], 1).is_ok());
        budgets.start -= Duration::from_secs(60);
        assert!(budgets.take([1; 32], 1).is_ok());
    }
}
