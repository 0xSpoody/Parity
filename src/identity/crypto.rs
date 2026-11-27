use super::{Error, Result};
use argon2::{Algorithm, Argon2, Params, PasswordHash, PasswordHasher, PasswordVerifier, Version};
use ring::{
    aead,
    rand::{SecureRandom, SystemRandom},
};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use tokio::sync::Semaphore;
use totp_rs::{Algorithm as OtpAlgorithm, Builder, Secret, Totp};
use uuid::Uuid;
use zeroize::Zeroizing;

pub(super) fn random<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| Error::Unavailable)?;
    Ok(bytes)
}

pub(super) fn token() -> Result<String> {
    Ok(hex::encode(random::<32>()?))
}

pub(super) fn digest(domain: &str, token: &str) -> Result<[u8; 32]> {
    if token.len() != 64
        || !token
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    {
        return Err(Error::Denied);
    }
    Ok(hash(domain, token.as_bytes()))
}

pub(super) fn hash(domain: &str, payload: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(domain);
    hash.update([0]);
    hash.update(payload);
    hash.finalize().into()
}

pub struct Keyring {
    active: u32,
    keys: HashMap<u32, aead::LessSafeKey>,
}

impl Keyring {
    pub fn new(active: u32, keys: impl IntoIterator<Item = (u32, [u8; 32])>) -> Result<Self> {
        let mut result = HashMap::new();
        for (version, key) in keys {
            let key = Zeroizing::new(key);
            let cipher = aead::UnboundKey::new(&aead::AES_256_GCM, key.as_ref())
                .map_err(|_| Error::Invalid)?;
            if version == 0
                || result
                    .insert(version, aead::LessSafeKey::new(cipher))
                    .is_some()
            {
                return Err(Error::Invalid);
            }
        }
        if !result.contains_key(&active) {
            return Err(Error::Invalid);
        }
        Ok(Self {
            active,
            keys: result,
        })
    }

    fn aad(domain: &str, owner: Uuid, version: &[u8; 4]) -> Vec<u8> {
        [
            b"parity/identity/v1/".as_slice(),
            domain.as_bytes(),
            owner.as_bytes(),
            version,
        ]
        .concat()
    }

    pub(super) fn seal(&self, domain: &str, owner: Uuid, secret: &[u8]) -> Result<Vec<u8>> {
        let version = self.active.to_be_bytes();
        let nonce = random()?;
        let key = &self.keys[&self.active];
        let mut value = Vec::with_capacity(16 + secret.len() + aead::MAX_TAG_LEN);
        value.extend(version);
        value.extend(nonce);
        value.extend(secret);
        let tag = key
            .seal_in_place_separate_tag(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(Self::aad(domain, owner, &version)),
                &mut value[16..],
            )
            .map_err(|_| Error::Unavailable)?;
        value.extend(tag.as_ref());
        Ok(value)
    }

    pub(super) fn open(
        &self,
        domain: &str,
        owner: Uuid,
        value: &[u8],
    ) -> Result<Zeroizing<Vec<u8>>> {
        let (header, body) = value.split_at_checked(16).ok_or(Error::Unavailable)?;
        let version: [u8; 4] = header[..4].try_into().map_err(|_| Error::Unavailable)?;
        let nonce = header[4..].try_into().map_err(|_| Error::Unavailable)?;
        let key = self
            .keys
            .get(&u32::from_be_bytes(version))
            .ok_or(Error::Unavailable)?;
        let mut plain = Zeroizing::new(body.to_vec());
        let size = key
            .open_in_place(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(Self::aad(domain, owner, &version)),
                &mut plain,
            )
            .map_err(|_| Error::Unavailable)?
            .len();
        plain.truncate(size);
        Ok(plain)
    }
}

pub struct Passwords {
    slots: Arc<Semaphore>,
    blocklist: HashSet<[u8; 32]>,
    dummy: String,
}

impl Passwords {
    pub fn new(slots: usize, blocklist: &str) -> Result<Self> {
        if !(1..=32).contains(&slots) || blocklist.len() > 32 * 1024 * 1024 {
            return Err(Error::Invalid);
        }
        let blocklist = blocklist
            .lines()
            .filter(|word| !word.is_empty())
            .map(|word| hash("blocklist", word.to_lowercase().as_bytes()))
            .collect();
        Ok(Self {
            slots: Arc::new(Semaphore::new(slots)),
            blocklist,
            dummy: Self::encode(token()?.as_bytes())?,
        })
    }

    fn hasher() -> Argon2<'static> {
        Argon2::new(
            Algorithm::Argon2id,
            Version::V0x13,
            Params::new(65_536, 3, 1, None).expect("valid policy"),
        )
    }

    fn encode(value: &[u8]) -> Result<String> {
        Self::hasher()
            .hash_password(value)
            .map(|hash| hash.to_string())
            .map_err(|_| Error::Unavailable)
    }

    pub(super) fn acceptable(&self, password: &str, address: Option<&str>) -> bool {
        if !(15..=256).contains(&password.chars().count()) || password.len() > 1024 {
            return false;
        }
        let folded = Zeroizing::new(password.to_lowercase());
        !self
            .blocklist
            .contains(&hash("blocklist", folded.as_bytes()))
            && !address.is_some_and(|address| {
                address == folded.as_str()
                    || address
                        .split_once('@')
                        .is_some_and(|(local, _)| local == folded.as_str())
            })
    }

    pub(super) async fn create(&self, password: String) -> Result<String> {
        let password = Zeroizing::new(password);
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Throttled)?;
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            Self::encode(password.as_bytes())
        })
        .await
        .map_err(|_| Error::Unavailable)?
    }

    pub(super) async fn verify(
        &self,
        password: String,
        stored: Option<String>,
    ) -> Result<Option<(String, Option<String>)>> {
        let password = Zeroizing::new(password);
        if password.len() > 1024 {
            return Ok(None);
        }
        let real = stored.is_some();
        let encoded = stored.unwrap_or_else(|| self.dummy.clone());
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Throttled)?;
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            let parsed = PasswordHash::new(&encoded).map_err(|_| Error::Unavailable)?;
            if Self::hasher()
                .verify_password(password.as_bytes(), &parsed)
                .is_err()
                || !real
            {
                return Ok(None);
            }
            let updated = if parsed.algorithm.as_str() == "argon2id"
                && parsed.version == Some(19)
                && parsed.params.get_decimal("m") == Some(65_536)
                && parsed.params.get_decimal("t") == Some(3)
                && parsed.params.get_decimal("p") == Some(1)
            {
                None
            } else {
                Some(Self::encode(password.as_bytes())?)
            };
            Ok(Some((encoded, updated)))
        })
        .await
        .map_err(|_| Error::Unavailable)?
    }
}

pub(super) fn totp(secret: &[u8], account: &str) -> Result<Totp> {
    let secret = Secret::new_stack(secret.try_into().map_err(|_| Error::Unavailable)?);
    Builder::new()
        .with_algorithm(OtpAlgorithm::SHA1)
        .with_digits(6)
        .with_skew(1)
        .with_step_duration(30)
        .with_secret(secret)
        .with_issuer(Some("Parity"))
        .with_account_name(account)
        .build()
        .map_err(|_| Error::Unavailable)
}

pub(super) fn accepted_step(
    secret: &[u8],
    code: &str,
    now: i64,
    prior: i64,
) -> Result<Option<i64>> {
    let generator = totp(secret, "account")?;
    if now < 60 || code.len() != 6 {
        return Ok(None);
    }
    Ok(generator
        .check(code, now as u64)
        .map(|step| step as i64)
        .filter(|step| *step > prior))
}
