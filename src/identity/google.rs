use super::{
    Authenticated, Error, Identity, Primary, Result,
    flow::{Binding, email_address},
};
use axum::http::header;
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header, jwk::JwkSet};
use serde::Deserialize;
use std::{
    collections::HashSet,
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::sync::Mutex;

const ISSUER: &str = "https://accounts.google.com";
const KEYS: &str = "https://www.googleapis.com/oauth2/v3/certs";

pub struct Google {
    audience: String,
    clients: HashSet<String>,
    http: reqwest::Client,
    keys: Mutex<Cached>,
}

struct Cached {
    keys: Option<(JwkSet, Instant)>,
    last_attempt: Option<Instant>,
}

#[derive(Deserialize)]
struct Claims {
    sub: String,
    aud: String,
    nonce: String,
    email: String,
    email_verified: bool,
    azp: Option<String>,
    hd: Option<String>,
}

pub(super) struct Verified {
    subject: String,
    email: String,
    google_authoritative_email: bool,
}

impl Google {
    pub fn new(audience: String, clients: impl IntoIterator<Item = String>) -> Result<Self> {
        let valid = |value: &str| {
            value.len() <= 255
                && value.ends_with(".apps.googleusercontent.com")
                && value
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'.')
        };
        let clients = clients.into_iter().collect::<HashSet<_>>();
        if !valid(&audience) || clients.len() > 20 || !clients.iter().all(|client| valid(client)) {
            return Err(Error::Invalid);
        }
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = reqwest::Client::builder()
            .https_only(true)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(5))
            .build()
            .map_err(|_| Error::Unavailable)?;
        Ok(Self {
            audience,
            clients,
            http,
            keys: Mutex::new(Cached {
                keys: None,
                last_attempt: None,
            }),
        })
    }

    async fn fetch(&self) -> Result<(JwkSet, Duration)> {
        let mut response = self
            .http
            .get(KEYS)
            .send()
            .await
            .map_err(|_| Error::Unavailable)?
            .error_for_status()
            .map_err(|_| Error::Unavailable)?;
        let max_age = response
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| {
                v.split(',')
                    .find_map(|x| x.trim().strip_prefix("max-age=")?.parse::<u64>().ok())
            })
            .unwrap_or(60);
        let age = response
            .headers()
            .get(header::AGE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let mut payload = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| Error::Unavailable)? {
            if payload.len() + chunk.len() > 64 * 1024 {
                return Err(Error::Unavailable);
            }
            payload.extend_from_slice(&chunk);
        }
        let keys: JwkSet = serde_json::from_slice(&payload).map_err(|_| Error::Unavailable)?;
        if keys.keys.is_empty() || keys.keys.len() > 32 {
            return Err(Error::Unavailable);
        }
        Ok((
            keys,
            Duration::from_secs(max_age.saturating_sub(age).min(21_600)),
        ))
    }

    async fn verify(&self, id: &str, nonce: &str) -> Result<Verified> {
        let kid = key_id(id)?;
        let mut cache = self.keys.lock().await;
        let now = Instant::now();
        if let Some(key) = cache
            .keys
            .as_ref()
            .filter(|(_, expiry)| *expiry > now)
            .and_then(|(keys, _)| keys.find(&kid))
        {
            return verify_signed(id, nonce, key, &self.audience, &self.clients);
        }
        if cache
            .last_attempt
            .is_some_and(|last| last.elapsed() < Duration::from_secs(10))
        {
            return Err(Error::Denied);
        }
        cache.last_attempt = Some(now);
        let (keys, lifetime) = self.fetch().await?;
        let verified = keys
            .find(&kid)
            .ok_or(Error::Denied)
            .and_then(|key| verify_signed(id, nonce, key, &self.audience, &self.clients));
        cache.keys = Some((keys, Instant::now() + lifetime));
        verified
    }
}

fn key_id(id: &str) -> Result<String> {
    if id.len() > 8192 {
        return Err(Error::Denied);
    }
    let header = decode_header(id).map_err(|_| Error::Denied)?;
    if header.alg != Algorithm::RS256 {
        return Err(Error::Denied);
    }
    header
        .kid
        .filter(|kid| !kid.is_empty() && kid.len() <= 128)
        .ok_or(Error::Denied)
}

fn verify_signed(
    id: &str,
    nonce: &str,
    key: &jsonwebtoken::jwk::Jwk,
    audience: &str,
    clients: &HashSet<String>,
) -> Result<Verified> {
    let mut policy = Validation::new(Algorithm::RS256);
    policy.leeway = 0;
    policy.set_audience(&[audience]);
    policy.set_issuer(&[ISSUER, "accounts.google.com"]);
    policy.set_required_spec_claims(&["iss", "sub", "aud", "exp"]);
    let key = DecodingKey::from_jwk(key).map_err(|_| Error::Denied)?;
    let claims = decode::<Claims>(id, &key, &policy)
        .map_err(|_| Error::Denied)?
        .claims;
    if claims.aud != audience
        || !claims.email_verified
        || !bool::from(claims.nonce.as_bytes().ct_eq(nonce.as_bytes()))
        || !(1..=255).contains(&claims.sub.len())
        || !claims.sub.bytes().all(|c| c.is_ascii_graphic())
        || claims
            .azp
            .as_ref()
            .is_some_and(|client| client != audience && !clients.contains(client))
    {
        return Err(Error::Denied);
    }
    let email = email_address(&claims.email).map_err(|_| Error::Denied)?;
    let google_authoritative_email = email.ends_with("@gmail.com")
        || claims.hd.as_ref().is_some_and(|domain| !domain.is_empty());
    Ok(Verified {
        subject: claims.sub,
        email,
        google_authoritative_email,
    })
}

impl Identity {
    pub async fn google_nonce(&self, auth: Option<Authenticated>) -> Result<super::Challenge> {
        let mut tx = self.db.begin().await?;
        let mut binding = Binding::default();
        if let Some(auth) = auth {
            binding.revision = Some(Self::lock_user(&mut tx, auth.user).await?);
            Self::confirm_session(&mut tx, auth).await?;
            binding.user = Some(auth.user);
            binding.context = Some(auth.session);
        }
        let challenge = Self::insert_challenge(&mut tx, "google", binding, 180).await?;
        tx.commit().await?;
        Ok(super::Challenge { challenge })
    }

    pub async fn google_login(
        &self,
        google: &Google,
        nonce: &str,
        assertion: &str,
    ) -> Result<Primary> {
        let verified = google.verify(assertion, nonce).await?;
        self.google_login_verified(nonce, verified).await
    }

    async fn google_login_verified(&self, nonce: &str, verified: Verified) -> Result<Primary> {
        let mut tx = self.db.begin().await?;
        let proof = Self::take_challenge(&mut tx, "google", nonce).await?;
        if proof.user_id.is_some() {
            return Err(Error::Denied);
        }
        Self::protect_email(&mut tx, &verified.email).await?;
        let existing: Option<uuid::Uuid> = sqlx::query_scalar(
            "SELECT user_id FROM identity.external_identity WHERE issuer=$1 AND subject=$2",
        )
        .bind(ISSUER)
        .bind(&verified.subject)
        .fetch_optional(&mut *tx)
        .await?;
        let (user, revision) = if let Some(user) = existing {
            let revision = Self::lock_user(&mut tx, user).await?;
            let still_linked: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT FROM identity.external_identity WHERE issuer=$1 AND subject=$2 AND user_id=$3)",
            ).bind(ISSUER).bind(&verified.subject).bind(user).fetch_one(&mut *tx).await?;
            if !still_linked {
                return Err(Error::Denied);
            }
            (user, revision)
        } else {
            if !verified.google_authoritative_email
                || Self::user_by_email(&mut tx, &verified.email)
                    .await?
                    .is_some()
            {
                return Err(Error::Denied);
            }
            let user = Self::create_user(&mut tx, &verified.email).await?;
            sqlx::query(
                "INSERT INTO identity.external_identity(issuer,subject,user_id) VALUES($1,$2,$3)",
            )
            .bind(ISSUER)
            .bind(verified.subject)
            .bind(user)
            .execute(&mut *tx)
            .await?;
            (user, 0)
        };
        let challenge = Self::primary(&mut tx, user, revision).await?;
        Self::audit(&mut tx, Some(user), "google_verified").await?;
        tx.commit().await?;
        Ok(challenge)
    }

    pub async fn google_link(
        &self,
        auth: Authenticated,
        google: &Google,
        nonce: &str,
        assertion: &str,
        code: &str,
    ) -> Result<()> {
        let verified = google.verify(assertion, nonce).await?;
        self.google_link_verified(auth, nonce, verified, code).await
    }

    async fn google_link_verified(
        &self,
        auth: Authenticated,
        nonce: &str,
        verified: Verified,
        code: &str,
    ) -> Result<()> {
        let mut tx = self.db.begin().await?;
        let revision = Self::lock_user(&mut tx, auth.user).await?;
        Self::confirm_session(&mut tx, auth).await?;
        let proof = Self::take_challenge(&mut tx, "google", nonce).await?;
        if (proof.user_id, proof.context, proof.credential_revision)
            != (Some(auth.user), Some(auth.session), Some(revision))
        {
            return Err(Error::Denied);
        }
        if !self.otp(&mut tx, auth.user, code).await? {
            tx.commit().await?;
            return Err(Error::Denied);
        }
        let change = sqlx::query("INSERT INTO identity.external_identity(issuer,subject,user_id) VALUES($1,$2,$3) ON CONFLICT DO NOTHING")
            .bind(ISSUER).bind(verified.subject).bind(auth.user).execute(&mut *tx).await?;
        if change.rows_affected() != 1 {
            return Err(Error::Denied);
        }
        self.credential_change(&mut tx, auth.user, "google_linked")
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn google_unlink(&self, auth: Authenticated, code: &str) -> Result<()> {
        let mut tx = self.db.begin().await?;
        Self::lock_user(&mut tx, auth.user).await?;
        Self::confirm_session(&mut tx, auth).await?;
        let password: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT FROM identity.password WHERE user_id=$1)")
                .bind(auth.user)
                .fetch_one(&mut *tx)
                .await?;
        if !password || !self.otp(&mut tx, auth.user, code).await? {
            tx.commit().await?;
            return Err(Error::Denied);
        }
        let change =
            sqlx::query("DELETE FROM identity.external_identity WHERE issuer=$1 AND user_id=$2")
                .bind(ISSUER)
                .bind(auth.user)
                .execute(&mut *tx)
                .await?;
        if change.rows_affected() != 1 {
            return Err(Error::Denied);
        }
        self.credential_change(&mut tx, auth.user, "google_unlinked")
            .await?;
        tx.commit().await?;
        Ok(())
    }
}

#[cfg(test)]
pub(super) mod fixtures {
    use super::*;
    use jsonwebtoken::{EncodingKey, Header, encode, jwk::Jwk};
    use rsa::{PrivateKey, pkcs1::EncodeRsaPrivateKey, rand_core::UnwrapErr};
    use serde_json::{Value, json};

    const CLIENT: &str = "parity-fixture.apps.googleusercontent.com";

    pub struct Signer {
        key: EncodingKey,
        public: Jwk,
    }

    impl Signer {
        pub fn new() -> Self {
            let key = PrivateKey::new(&mut UnwrapErr(getrandom::SysRng), 2048).unwrap();
            let encoded = key.to_pkcs1_der().unwrap();
            let key = EncodingKey::from_rsa_der(encoded.as_bytes());
            let mut public = Jwk::from_encoding_key(&key, Algorithm::RS256).unwrap();
            public.common.key_id = Some("isolated-fixture".into());
            Self { key, public }
        }

        pub async fn provider(&self) -> Google {
            let google = Google::new(CLIENT.into(), []).unwrap();
            google.keys.lock().await.keys = Some((
                JwkSet {
                    keys: vec![self.public.clone()],
                },
                Instant::now() + Duration::from_secs(120),
            ));
            google
        }

        pub fn claims(&self, nonce: &str, email: &str, subject: &str) -> Value {
            json!({
                "iss": ISSUER, "sub": subject, "aud": CLIENT, "nonce": nonce,
                "email": email, "email_verified": true, "exp": chrono::Utc::now().timestamp() + 60,
            })
        }

        pub fn sign(&self, claims: &Value) -> String {
            let mut header = Header::new(Algorithm::RS256);
            header.kid = self.public.common.key_id.clone();
            encode(&header, claims, &self.key).unwrap()
        }
    }

    #[tokio::test]
    async fn google_claims_and_signature_are_required() {
        let signer = Signer::new();
        let google = signer.provider().await;
        let claims = signer.claims(
            "issued-nonce",
            "fixture@gmail.com",
            "google-fixture-subject",
        );
        let valid = signer.sign(&claims);
        assert!(google.verify(&valid, "issued-nonce").await.is_ok());
        assert!(matches!(
            google.verify(&valid, "different-nonce").await,
            Err(Error::Denied)
        ));
        for (claim, value) in [
            ("iss", json!("https://invalid.example.test")),
            ("aud", json!("unregistered.apps.googleusercontent.com")),
            ("exp", json!(100_i64)),
            ("sub", json!("")),
            ("azp", json!("unregistered.apps.googleusercontent.com")),
            ("email_verified", json!(false)),
        ] {
            let mut altered = claims.clone();
            altered[claim] = value;
            assert!(
                matches!(
                    google.verify(&signer.sign(&altered), "issued-nonce").await,
                    Err(Error::Denied)
                ),
                "misconfigured {claim}"
            );
        }
        let other_signer = Signer::new();
        assert!(matches!(
            google
                .verify(&other_signer.sign(&claims), "issued-nonce")
                .await,
            Err(Error::Denied)
        ));
    }
}
