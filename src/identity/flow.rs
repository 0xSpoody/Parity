use super::{Authenticated, Error, Identity, Result, Tokens, Tx, crypto};
use serde::Serialize;
use sqlx::FromRow;
use uuid::Uuid;
use zeroize::Zeroizing;

#[derive(Serialize)]
pub struct Challenge {
    pub challenge: String,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Next {
    Enroll,
    Totp,
}

#[derive(Serialize)]
pub struct Primary {
    pub challenge: String,
    pub next: Next,
}

#[derive(Serialize)]
pub struct Enrollment {
    pub challenge: String,
    pub setup_uri: String,
}

#[derive(Serialize)]
pub struct EnrollmentResult {
    pub tokens: Tokens,
    pub recovery_codes: Vec<String>,
}

#[derive(FromRow)]
pub(super) struct Pending {
    pub token: Vec<u8>,
    pub user_id: Option<Uuid>,
    pub address: Option<String>,
    pub context: Option<Uuid>,
    pub credential_revision: Option<i64>,
    pub sealed: Option<Vec<u8>>,
}

#[derive(Default)]
pub(super) struct Binding<'a> {
    pub user: Option<Uuid>,
    pub address: Option<&'a str>,
    pub context: Option<Uuid>,
    pub revision: Option<i64>,
    pub sealed: Option<Vec<u8>>,
}

pub(super) fn email_address(input: &str) -> Result<String> {
    let value = input.trim().to_ascii_lowercase();
    let (local, domain) = value.split_once('@').ok_or(Error::Invalid)?;
    if value.len() > 254
        || local.len() > 64
        || local.starts_with('.')
        || local.ends_with('.')
        || local.contains("..")
        || local.is_empty()
        || !domain.contains('.')
        || !local
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".!#$%&'*+-/=?^_`{|}~".contains(&b))
        || !domain.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
    {
        return Err(Error::Invalid);
    }
    Ok(value)
}

impl Identity {
    pub(super) async fn insert_challenge(
        tx: &mut Tx<'_>,
        operation: &str,
        binding: Binding<'_>,
        ttl: i32,
    ) -> Result<String> {
        let code = crypto::token()?;
        sqlx::query("INSERT INTO identity.challenge(token,operation,user_id,address,context,credential_revision,sealed,expires_at) VALUES($1,$2,$3,$4,$5,$6,$7,now()+make_interval(secs=>$8))")
            .bind(crypto::digest(operation, &code)?.as_slice()).bind(operation).bind(binding.user)
            .bind(binding.address).bind(binding.context).bind(binding.revision).bind(binding.sealed)
            .bind(f64::from(ttl)).execute(&mut **tx).await?;
        Ok(code)
    }

    async fn find_pending(&self, operation: &str, code: &str) -> Result<Pending> {
        let digest = crypto::digest(operation, code)?;
        sqlx::query_as("SELECT token,user_id,address,context,credential_revision,sealed FROM identity.challenge WHERE token=$1 AND operation=$2 AND expires_at>now() AND attempts<5")
            .bind(digest.as_slice()).bind(operation).fetch_optional(&self.db).await?.ok_or(Error::Denied)
    }

    pub(super) async fn take_challenge(
        tx: &mut Tx<'_>,
        operation: &str,
        code: &str,
    ) -> Result<Pending> {
        let digest = crypto::digest(operation, code)?;
        sqlx::query_as("DELETE FROM identity.challenge WHERE token=$1 AND operation=$2 AND expires_at>now() AND attempts<5 RETURNING token,user_id,address,context,credential_revision,sealed")
            .bind(digest.as_slice()).bind(operation).fetch_optional(&mut **tx).await?.ok_or(Error::Denied)
    }

    // Failed OTP attempts must commit without consuming an otherwise valid challenge.
    async fn attempt(tx: &mut Tx<'_>, pending: &Pending) -> Result<()> {
        let row = sqlx::query("UPDATE identity.challenge SET attempts=attempts+1 WHERE token=$1 AND expires_at>now() AND attempts<5")
            .bind(&pending.token).execute(&mut **tx).await?;
        if row.rows_affected() != 1 {
            return Err(Error::Denied);
        }
        Ok(())
    }

    pub(super) async fn otp_budget(tx: &mut Tx<'_>, user: Uuid) -> Result<()> {
        let changed = sqlx::query(
            "UPDATE identity.users SET
             otp_attempts=CASE WHEN otp_window < now()-interval '1 minute' THEN 1 ELSE otp_attempts+1 END,
             otp_window=CASE WHEN otp_window < now()-interval '1 minute' THEN now() ELSE otp_window END
             WHERE id=$1 AND (otp_window < now()-interval '1 minute' OR otp_attempts<12)",
        )
        .bind(user)
        .execute(&mut **tx)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(Error::Throttled);
        }
        Ok(())
    }

    async fn remove_challenge(tx: &mut Tx<'_>, pending: &Pending) -> Result<()> {
        sqlx::query("DELETE FROM identity.challenge WHERE token=$1")
            .bind(&pending.token)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    pub(super) async fn protect_email(tx: &mut Tx<'_>, address: &str) -> Result<()> {
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 8151))")
            .bind(address)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    pub(super) async fn user_by_email(tx: &mut Tx<'_>, address: &str) -> Result<Option<Uuid>> {
        Ok(
            sqlx::query_scalar("SELECT user_id FROM identity.email WHERE address=$1")
                .bind(address)
                .fetch_optional(&mut **tx)
                .await?,
        )
    }

    pub(super) async fn create_user(tx: &mut Tx<'_>, address: &str) -> Result<Uuid> {
        let user = Uuid::new_v4();
        sqlx::query("INSERT INTO identity.users(id) VALUES($1)")
            .bind(user)
            .execute(&mut **tx)
            .await?;
        sqlx::query("INSERT INTO identity.email(address,user_id) VALUES($1,$2)")
            .bind(address)
            .bind(user)
            .execute(&mut **tx)
            .await?;
        Self::audit(tx, Some(user), "account_created").await?;
        Self::audit(tx, Some(user), "email_verified").await?;
        Ok(user)
    }

    pub async fn request_email(&self, input: &str, reset: bool) -> Result<()> {
        let address = email_address(input)?;
        let mut tx = self.db.begin().await?;
        let user = Self::user_by_email(&mut tx, &address).await?;
        if reset {
            if let Some(user) = user {
                let revision = Self::lock_user(&mut tx, user).await?;
                let has_password: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT FROM identity.password WHERE user_id=$1)",
                )
                .bind(user)
                .fetch_one(&mut *tx)
                .await?;
                if has_password {
                    let code = Self::insert_challenge(
                        &mut tx,
                        "reset",
                        Binding {
                            user: Some(user),
                            address: Some(&address),
                            revision: Some(revision),
                            ..Default::default()
                        },
                        900,
                    )
                    .await?;
                    self.email(&mut tx, &address, "reset", Some(&code), 900)
                        .await?;
                }
            }
        } else if user.is_none() {
            let code = Self::insert_challenge(
                &mut tx,
                "register",
                Binding {
                    address: Some(&address),
                    ..Default::default()
                },
                900,
            )
            .await?;
            self.email(&mut tx, &address, "register", Some(&code), 900)
                .await?;
        }
        Self::audit(
            &mut tx,
            None,
            if reset {
                "reset_requested"
            } else {
                "registration_requested"
            },
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn verify_email(
        &self,
        code: &str,
        password: String,
        reset: bool,
    ) -> Result<Option<Primary>> {
        let operation = if reset { "reset" } else { "register" };
        let hint = self.find_pending(operation, code).await?;
        let password = Zeroizing::new(password);
        if !self
            .passwords
            .acceptable(&password, hint.address.as_deref())
        {
            return Err(Error::Invalid);
        }
        let password = self.passwords.create(password.to_string()).await?;
        let mut tx = self.db.begin().await?;
        let primary = if reset {
            let user = hint.user_id.ok_or(Error::Denied)?;
            let revision = Self::lock_user(&mut tx, user).await?;
            let proof = Self::take_challenge(&mut tx, operation, code).await?;
            if proof.credential_revision != Some(revision) {
                return Err(Error::Denied);
            }
            sqlx::query("UPDATE identity.password SET phc=$2 WHERE user_id=$1")
                .bind(user)
                .bind(password)
                .execute(&mut *tx)
                .await?;
            self.credential_change(&mut tx, user, "password_reset")
                .await?;
            None
        } else {
            let proof = Self::take_challenge(&mut tx, operation, code).await?;
            let address = proof.address.ok_or(Error::Denied)?;
            Self::protect_email(&mut tx, &address).await?;
            if Self::user_by_email(&mut tx, &address).await?.is_some() {
                tx.commit().await?;
                return Err(Error::Denied);
            }
            let user = Self::create_user(&mut tx, &address).await?;
            sqlx::query("INSERT INTO identity.password(user_id,phc) VALUES($1,$2)")
                .bind(user)
                .bind(password)
                .execute(&mut *tx)
                .await?;
            Some(Self::primary(&mut tx, user, 0).await?)
        };
        tx.commit().await?;
        Ok(primary)
    }

    pub(super) async fn primary(tx: &mut Tx<'_>, user: Uuid, revision: i64) -> Result<Primary> {
        let mfa: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT FROM identity.mfa WHERE user_id=$1)")
                .bind(user)
                .fetch_one(&mut **tx)
                .await?;
        let challenge = Self::insert_challenge(
            tx,
            "primary",
            Binding {
                user: Some(user),
                revision: Some(revision),
                ..Default::default()
            },
            300,
        )
        .await?;
        Ok(Primary {
            challenge,
            next: if mfa { Next::Totp } else { Next::Enroll },
        })
    }

    pub async fn login(&self, address: &str, password: String) -> Result<Primary> {
        let address = email_address(address).ok();
        let found: Option<(Uuid, i64, String)> = sqlx::query_as("SELECT e.user_id,u.credential_revision,p.phc FROM identity.email e JOIN identity.password p USING(user_id) JOIN identity.users u ON u.id=e.user_id WHERE e.address=$1")
            .bind(address.as_deref()).fetch_optional(&self.db).await?;
        let (user, revision, stored) = match found {
            Some((user, revision, stored)) => (Some(user), revision, Some(stored)),
            None => (None, 0, None),
        };
        let verified = self.passwords.verify(password, stored).await?;
        let mut tx = self.db.begin().await?;
        let (Some(user), Some((old, upgraded))) = (user, verified) else {
            Self::audit(&mut tx, None, "login_denied").await?;
            tx.commit().await?;
            return Err(Error::Denied);
        };
        if Self::lock_user(&mut tx, user).await? != revision {
            return Err(Error::Denied);
        }
        if let Some(upgraded) = upgraded {
            sqlx::query("UPDATE identity.password SET phc=$3 WHERE user_id=$1 AND phc=$2")
                .bind(user)
                .bind(old)
                .bind(upgraded)
                .execute(&mut *tx)
                .await?;
        }
        let primary = Self::primary(&mut tx, user, revision).await?;
        Self::audit(&mut tx, Some(user), "primary_verified").await?;
        tx.commit().await?;
        Ok(primary)
    }

    pub async fn start_mfa(&self, ticket: &str, recovery: bool) -> Result<Enrollment> {
        let operation = if recovery { "recover" } else { "primary" };
        let hint = self.find_pending(operation, ticket).await?;
        let user = hint.user_id.ok_or(Error::Denied)?;
        let mut tx = self.db.begin().await?;
        let revision = Self::lock_user(&mut tx, user).await?;
        let proof = Self::take_challenge(&mut tx, operation, ticket).await?;
        if proof.credential_revision != Some(revision) {
            return Err(Error::Denied);
        }
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT FROM identity.mfa WHERE user_id=$1)")
                .bind(user)
                .fetch_one(&mut *tx)
                .await?;
        if exists != recovery {
            return Err(Error::Denied);
        }
        let enrollment = self.enrollment(&mut tx, user, revision, recovery).await?;
        tx.commit().await?;
        Ok(enrollment)
    }

    async fn enrollment(
        &self,
        tx: &mut Tx<'_>,
        user: Uuid,
        revision: i64,
        replacing: bool,
    ) -> Result<Enrollment> {
        let address: String =
            sqlx::query_scalar("SELECT address FROM identity.email WHERE user_id=$1")
                .bind(user)
                .fetch_one(&mut **tx)
                .await?;
        let secret = Zeroizing::new(crypto::random::<20>()?);
        let setup_uri = crypto::totp(secret.as_slice(), &address)?
            .to_url()
            .map_err(|_| Error::Unavailable)?;
        let sealed = self.keys.seal("totp", user, secret.as_slice())?;
        let challenge = Self::insert_challenge(
            tx,
            "enroll",
            Binding {
                user: Some(user),
                revision: Some(revision),
                context: replacing.then_some(user),
                sealed: Some(sealed),
                ..Default::default()
            },
            300,
        )
        .await?;
        Ok(Enrollment {
            challenge,
            setup_uri,
        })
    }

    pub async fn confirm_mfa(
        &self,
        ticket: &str,
        code: &str,
        device: &str,
    ) -> Result<EnrollmentResult> {
        let pending = self.find_pending("enroll", ticket).await?;
        let user = pending.user_id.ok_or(Error::Denied)?;
        let sealed = pending.sealed.as_deref().ok_or(Error::Denied)?;
        let mut tx = self.db.begin().await?;
        if Some(Self::lock_user(&mut tx, user).await?) != pending.credential_revision {
            return Err(Error::Denied);
        }
        Self::attempt(&mut tx, &pending).await?;
        Self::otp_budget(&mut tx, user).await?;
        let secret = self.keys.open("totp", user, sealed)?;
        let Some(step) = crypto::accepted_step(&secret, code, UtcNow::seconds(), 0)? else {
            Self::audit(&mut tx, Some(user), "otp_denied").await?;
            tx.commit().await?;
            return Err(Error::Denied);
        };
        if pending.context == Some(user) {
            sqlx::query("UPDATE identity.mfa SET sealed=$2,accepted_step=$3 WHERE user_id=$1")
                .bind(user)
                .bind(sealed)
                .bind(step)
                .execute(&mut *tx)
                .await?;
        } else {
            sqlx::query("INSERT INTO identity.mfa(user_id,sealed,accepted_step) VALUES($1,$2,$3)")
                .bind(user)
                .bind(sealed)
                .bind(step)
                .execute(&mut *tx)
                .await?;
        }
        Self::remove_challenge(&mut tx, &pending).await?;
        self.credential_change(
            &mut tx,
            user,
            if pending.context.is_some() {
                "mfa_replaced"
            } else {
                "mfa_enrolled"
            },
        )
        .await?;
        let recovery_codes = self.new_recovery_set(&mut tx, user).await?;
        let tokens = self.issue(&mut tx, user, device).await?;
        tx.commit().await?;
        Ok(EnrollmentResult {
            tokens,
            recovery_codes,
        })
    }

    pub(super) async fn otp(&self, tx: &mut Tx<'_>, user: Uuid, code: &str) -> Result<bool> {
        Self::otp_budget(tx, user).await?;
        let Some((sealed, prior)): Option<(Vec<u8>, i64)> =
            sqlx::query_as("SELECT sealed,accepted_step FROM identity.mfa WHERE user_id=$1")
                .bind(user)
                .fetch_optional(&mut **tx)
                .await?
        else {
            return Ok(false);
        };
        let secret = self.keys.open("totp", user, &sealed)?;
        let Some(step) = crypto::accepted_step(&secret, code, UtcNow::seconds(), prior)? else {
            Self::audit(tx, Some(user), "otp_denied").await?;
            return Ok(false);
        };
        sqlx::query("UPDATE identity.mfa SET accepted_step=$2 WHERE user_id=$1")
            .bind(user)
            .bind(step)
            .execute(&mut **tx)
            .await?;
        Ok(true)
    }

    pub async fn finish_login(&self, ticket: &str, code: &str, device: &str) -> Result<Tokens> {
        let pending = self.find_pending("primary", ticket).await?;
        let user = pending.user_id.ok_or(Error::Denied)?;
        let mut tx = self.db.begin().await?;
        if Some(Self::lock_user(&mut tx, user).await?) != pending.credential_revision {
            return Err(Error::Denied);
        }
        Self::attempt(&mut tx, &pending).await?;
        if !self.otp(&mut tx, user, code).await? {
            tx.commit().await?;
            return Err(Error::Denied);
        }
        Self::remove_challenge(&mut tx, &pending).await?;
        let tokens = self.issue(&mut tx, user, device).await?;
        tx.commit().await?;
        Ok(tokens)
    }

    pub async fn recover(&self, ticket: &str, code: &str) -> Result<Challenge> {
        let pending = self.find_pending("primary", ticket).await?;
        let user = pending.user_id.ok_or(Error::Denied)?;
        let digest = crypto::digest("recovery", code)?;
        let mut tx = self.db.begin().await?;
        let revision = Self::lock_user(&mut tx, user).await?;
        if Some(revision) != pending.credential_revision {
            return Err(Error::Denied);
        }
        Self::attempt(&mut tx, &pending).await?;
        Self::otp_budget(&mut tx, user).await?;
        let row = sqlx::query("DELETE FROM identity.recovery WHERE user_id=$1 AND token=$2")
            .bind(user)
            .bind(digest.as_slice())
            .execute(&mut *tx)
            .await?;
        if row.rows_affected() != 1 {
            Self::audit(&mut tx, Some(user), "recovery_denied").await?;
            tx.commit().await?;
            return Err(Error::Denied);
        }
        Self::remove_challenge(&mut tx, &pending).await?;
        self.credential_change(&mut tx, user, "recovery_started")
            .await?;
        let challenge = Self::insert_challenge(
            &mut tx,
            "recover",
            Binding {
                user: Some(user),
                revision: Some(revision + 1),
                ..Default::default()
            },
            300,
        )
        .await?;
        tx.commit().await?;
        Ok(Challenge { challenge })
    }

    async fn new_recovery_set(&self, tx: &mut Tx<'_>, user: Uuid) -> Result<Vec<String>> {
        sqlx::query("DELETE FROM identity.recovery WHERE user_id=$1")
            .bind(user)
            .execute(&mut **tx)
            .await?;
        let mut codes = Vec::with_capacity(8);
        for _ in 0..8 {
            let code = crypto::token()?;
            sqlx::query("INSERT INTO identity.recovery(user_id,token) VALUES($1,$2)")
                .bind(user)
                .bind(crypto::digest("recovery", &code)?.as_slice())
                .execute(&mut **tx)
                .await?;
            codes.push(code);
        }
        self.notify(tx, user, "recovery_rotated").await?;
        Ok(codes)
    }

    pub async fn regenerate(&self, auth: Authenticated, code: &str) -> Result<Vec<String>> {
        let mut tx = self.db.begin().await?;
        Self::lock_user(&mut tx, auth.user).await?;
        Self::confirm_session(&mut tx, auth).await?;
        if !self.otp(&mut tx, auth.user, code).await? {
            tx.commit().await?;
            return Err(Error::Denied);
        }
        let codes = self.new_recovery_set(&mut tx, auth.user).await?;
        tx.commit().await?;
        Ok(codes)
    }

    pub async fn replace(&self, auth: Authenticated, code: &str) -> Result<Enrollment> {
        let mut tx = self.db.begin().await?;
        let revision = Self::lock_user(&mut tx, auth.user).await?;
        Self::confirm_session(&mut tx, auth).await?;
        if !self.otp(&mut tx, auth.user, code).await? {
            tx.commit().await?;
            return Err(Error::Denied);
        }
        let enrollment = self.enrollment(&mut tx, auth.user, revision, true).await?;
        tx.commit().await?;
        Ok(enrollment)
    }
}

struct UtcNow;
impl UtcNow {
    fn seconds() -> i64 {
        chrono::Utc::now().timestamp()
    }
}
