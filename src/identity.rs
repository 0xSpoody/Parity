mod crypto;
pub mod financial;
mod flow;
pub mod google;
pub mod http;
#[cfg(test)]
mod tests;

pub use crypto::{Keyring, Passwords};
pub use flow::{Challenge, Enrollment, EnrollmentResult, Next, Primary};

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./identity-migrations");

pub async fn migrate_isolated(conn: &mut sqlx::PgConnection) -> anyhow::Result<()> {
    let (database, user, loopback): (String, String, bool) = sqlx::query_as(
        "SELECT current_database()::text,session_user::text,coalesce(host(inet_server_addr())='127.0.0.1',false)",
    ).fetch_one(&mut *conn).await?;
    anyhow::ensure!(
        database.strip_prefix("parity_test_").is_some_and(
            |suffix| suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
        ) && user == "parity_test_admin"
            && loopback,
        "identity migrations require an isolated disposable database"
    );
    sqlx::raw_sql(
        "CREATE SCHEMA IF NOT EXISTS identity_migrations;
        REVOKE ALL ON SCHEMA identity_migrations FROM PUBLIC;
        SET search_path=identity_migrations,pg_catalog",
    )
    .execute(&mut *conn)
    .await?;
    let result = MIGRATOR.run_direct(conn).await;
    sqlx::query("RESET search_path").execute(conn).await?;
    result?;
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Denied,
    Invalid,
    Throttled,
    Unavailable,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Denied => "authentication denied",
            Self::Invalid => "invalid input",
            Self::Throttled => "try again later",
            Self::Unavailable => "identity temporarily unavailable",
        })
    }
}

impl std::error::Error for Error {}

impl From<sqlx::Error> for Error {
    fn from(_: sqlx::Error) -> Self {
        // Driver errors can contain credentials or personally identifying query values.
        Self::Unavailable
    }
}

pub type Result<T> = std::result::Result<T, Error>;
type Tx<'a> = Transaction<'a, Postgres>;

#[derive(Clone, Copy)]
pub struct Policy {
    pub access_seconds: i32,
    pub idle_seconds: i32,
    pub absolute_seconds: i32,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            access_seconds: 300,
            idle_seconds: 604_800,
            absolute_seconds: 2_592_000,
        }
    }
}

pub struct Identity {
    db: PgPool,
    keys: Keyring,
    passwords: Passwords,
    policy: Policy,
}

#[derive(Serialize)]
pub struct Tokens {
    pub access: String,
    pub refresh: String,
    pub expires_in: i32,
}

#[derive(Clone, Copy)]
pub struct Authenticated {
    user: Uuid,
    session: Uuid,
    access_digest: [u8; 32],
}

impl Authenticated {
    pub fn user(self) -> Uuid {
        self.user
    }
}

#[derive(Serialize, sqlx::FromRow)]
pub struct Device {
    pub id: Uuid,
    pub device: String,
    pub created_at: DateTime<Utc>,
    pub last_active: DateTime<Utc>,
    pub current: bool,
}

#[derive(Serialize, sqlx::FromRow)]
pub struct SecurityStatus {
    pub email: String,
    pub password: bool,
    pub google: bool,
    pub mfa: bool,
}

#[derive(Serialize, sqlx::FromRow)]
pub struct Watchlist {
    pub id: Uuid,
    pub name: String,
}

impl Identity {
    pub async fn prune_ephemeral(&self) -> Result<i32> {
        Ok(sqlx::query_scalar("SELECT identity.prune_ephemeral(200)")
            .fetch_one(&self.db)
            .await?)
    }

    pub fn new(db: PgPool, keys: Keyring, passwords: Passwords, policy: Policy) -> Result<Self> {
        if !(5..=900).contains(&policy.access_seconds)
            || policy.idle_seconds < policy.access_seconds
            || policy.absolute_seconds < policy.idle_seconds
            || policy.absolute_seconds > 7_776_000
        {
            return Err(Error::Invalid);
        }
        Ok(Self {
            db,
            keys,
            passwords,
            policy,
        })
    }

    async fn lock_user(tx: &mut Tx<'_>, user: Uuid) -> Result<i64> {
        sqlx::query_scalar("SELECT credential_revision FROM identity.users WHERE id=$1 FOR UPDATE")
            .bind(user)
            .fetch_optional(&mut **tx)
            .await?
            .ok_or(Error::Denied)
    }

    async fn audit(tx: &mut Tx<'_>, user: Option<Uuid>, event: &'static str) -> Result<()> {
        sqlx::query("INSERT INTO identity.audit(id,user_id,event) VALUES($1,$2,$3)")
            .bind(Uuid::new_v4())
            .bind(user)
            .bind(event)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    async fn email(
        &self,
        tx: &mut Tx<'_>,
        address: &str,
        event: &'static str,
        token: Option<&str>,
        ttl: i32,
    ) -> Result<()> {
        let id = Uuid::new_v4();
        let sealed = token
            .map(|value| self.keys.seal("mail", id, value.as_bytes()))
            .transpose()?;
        sqlx::query("INSERT INTO identity.email_outbox(id,address,event,sealed,expires_at) VALUES($1,$2,$3,$4,now()+make_interval(secs=>$5))")
            .bind(id).bind(address).bind(event).bind(sealed).bind(f64::from(ttl))
            .execute(&mut **tx).await?;
        Ok(())
    }

    async fn notify(&self, tx: &mut Tx<'_>, user: Uuid, event: &'static str) -> Result<()> {
        let address: String =
            sqlx::query_scalar("SELECT address FROM identity.email WHERE user_id=$1")
                .bind(user)
                .fetch_one(&mut **tx)
                .await?;
        self.email(tx, &address, event, None, 86_400).await?;
        Self::audit(tx, Some(user), event).await
    }

    async fn credential_change(
        &self,
        tx: &mut Tx<'_>,
        user: Uuid,
        event: &'static str,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE identity.users SET credential_revision=credential_revision+1 WHERE id=$1",
        )
        .bind(user)
        .execute(&mut **tx)
        .await?;
        Self::revoke_in(tx, user, None).await?;
        self.notify(tx, user, event).await
    }

    async fn revoke_in(tx: &mut Tx<'_>, user: Uuid, id: Option<Uuid>) -> Result<()> {
        sqlx::query("UPDATE identity.session SET revoked_at=now() WHERE user_id=$1 AND ($2::uuid IS NULL OR id=$2) AND revoked_at IS NULL")
            .bind(user).bind(id).execute(&mut **tx).await?;
        Ok(())
    }

    async fn issue(&self, tx: &mut Tx<'_>, user: Uuid, device: &str) -> Result<Tokens> {
        let device = device.trim();
        if !(1..=80).contains(&device.chars().count()) || device.chars().any(char::is_control) {
            return Err(Error::Invalid);
        }
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM identity.session WHERE user_id=$1 AND revoked_at IS NULL AND least(absolute_expiry,idle_expiry)>now()")
            .bind(user).fetch_one(&mut **tx).await?;
        if count >= 20 {
            return Err(Error::Throttled);
        }
        let id = Uuid::new_v4();
        let tokens = self.new_tokens()?;
        sqlx::query("INSERT INTO identity.session(id,user_id,device,absolute_expiry,idle_expiry,access_expiry,access_digest) VALUES($1,$2,$3,now()+make_interval(secs=>$4),now()+make_interval(secs=>$5),now()+make_interval(secs=>$6),$7)")
            .bind(id).bind(user).bind(device).bind(f64::from(self.policy.absolute_seconds))
            .bind(f64::from(self.policy.idle_seconds)).bind(f64::from(self.policy.access_seconds))
            .bind(crypto::digest("access", &tokens.access)?.as_slice()).execute(&mut **tx).await?;
        Self::insert_refresh(tx, id, &tokens.refresh).await?;
        self.notify(tx, user, "session_created").await?;
        Ok(tokens)
    }

    fn new_tokens(&self) -> Result<Tokens> {
        Ok(Tokens {
            access: crypto::token()?,
            refresh: crypto::token()?,
            expires_in: self.policy.access_seconds,
        })
    }

    async fn insert_refresh(tx: &mut Tx<'_>, id: Uuid, refresh: &str) -> Result<()> {
        sqlx::query("INSERT INTO identity.refresh(digest,session_id) VALUES($1,$2)")
            .bind(crypto::digest("refresh", refresh)?.as_slice())
            .bind(id)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    pub async fn refresh(&self, submitted: &str) -> Result<Tokens> {
        let digest = crypto::digest("refresh", submitted)?;
        let mut tx = self.db.begin().await?;
        let (id, user): (Uuid, Uuid) = sqlx::query_as("SELECT r.session_id,s.user_id FROM identity.refresh r JOIN identity.session s ON r.session_id=s.id WHERE r.digest=$1")
            .bind(digest.as_slice()).fetch_optional(&mut *tx).await?.ok_or(Error::Denied)?;
        Self::lock_user(&mut tx, user).await?;
        let (active, rotated): (bool, bool) = sqlx::query_as("SELECT s.revoked_at IS NULL AND least(s.absolute_expiry,s.idle_expiry)>statement_timestamp(), r.rotated_at IS NOT NULL FROM identity.refresh r JOIN identity.session s ON r.session_id=s.id WHERE r.digest=$1")
            .bind(digest.as_slice()).fetch_optional(&mut *tx).await?.ok_or(Error::Denied)?;
        if !active {
            return Err(Error::Denied);
        }
        if rotated {
            Self::revoke_in(&mut tx, user, Some(id)).await?;
            self.notify(&mut tx, user, "refresh_reuse").await?;
            tx.commit().await?;
            return Err(Error::Denied);
        }
        let tokens = self.new_tokens()?;
        sqlx::query("UPDATE identity.refresh SET rotated_at=now() WHERE digest=$1")
            .bind(digest.as_slice())
            .execute(&mut *tx)
            .await?;
        Self::insert_refresh(&mut tx, id, &tokens.refresh).await?;
        sqlx::query("UPDATE identity.session SET access_digest=$2,last_active=statement_timestamp(),idle_expiry=least(absolute_expiry,statement_timestamp()+make_interval(secs=>$3)),access_expiry=least(absolute_expiry,statement_timestamp()+make_interval(secs=>$4)) WHERE id=$1")
            .bind(id).bind(crypto::digest("access", &tokens.access)?.as_slice())
            .bind(f64::from(self.policy.idle_seconds)).bind(f64::from(self.policy.access_seconds)).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(tokens)
    }

    pub async fn authenticate(&self, submitted: &str) -> Result<Authenticated> {
        let access_digest = crypto::digest("access", submitted)?;
        let (user, session) = sqlx::query_as("SELECT user_id,id FROM identity.session WHERE access_digest=$1 AND revoked_at IS NULL AND least(access_expiry,idle_expiry,absolute_expiry)>now()")
            .bind(access_digest.as_slice()).fetch_optional(&self.db).await?.ok_or(Error::Denied)?;
        Ok(Authenticated {
            user,
            session,
            access_digest,
        })
    }

    async fn confirm_session(tx: &mut Tx<'_>, auth: Authenticated) -> Result<()> {
        let active: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM identity.session WHERE id=$1 AND user_id=$2 AND access_digest=$3 AND revoked_at IS NULL AND least(access_expiry,idle_expiry,absolute_expiry)>statement_timestamp())")
            .bind(auth.session).bind(auth.user).bind(auth.access_digest.as_slice()).fetch_one(&mut **tx).await?;
        if active { Ok(()) } else { Err(Error::Denied) }
    }

    pub async fn devices(&self, auth: Authenticated) -> Result<Vec<Device>> {
        Ok(sqlx::query_as("SELECT id,device,created_at,last_active,id=$2 AS current FROM identity.session WHERE user_id=$1 AND revoked_at IS NULL AND least(idle_expiry,absolute_expiry)>now() ORDER BY created_at DESC")
            .bind(auth.user).bind(auth.session).fetch_all(&self.db).await?)
    }

    pub async fn security_status(&self, auth: Authenticated) -> Result<SecurityStatus> {
        Ok(sqlx::query_as("SELECT e.address AS email, EXISTS(SELECT FROM identity.password p WHERE p.user_id=e.user_id) AS password, EXISTS(SELECT FROM identity.external_identity x WHERE x.user_id=e.user_id) AS google, EXISTS(SELECT FROM identity.mfa m WHERE m.user_id=e.user_id) AS mfa FROM identity.email e WHERE user_id=$1")
            .bind(auth.user).fetch_one(&self.db).await?)
    }

    pub async fn revoke(&self, auth: Authenticated, target: Option<Uuid>) -> Result<()> {
        let mut tx = self.db.begin().await?;
        Self::lock_user(&mut tx, auth.user).await?;
        Self::confirm_session(&mut tx, auth).await?;
        Self::revoke_in(&mut tx, auth.user, target).await?;
        Self::audit(&mut tx, Some(auth.user), "session_revoked").await?;
        tx.commit().await?;
        Ok(())
    }

    /// Resolves the independently provisioned financial principal using live session state.
    pub async fn financial_principal(&self, access: &str) -> Result<crate::execution::Principal> {
        let principal = sqlx::query_scalar("SELECT p.principal_id FROM identity.session s JOIN identity.financial_principal p USING(user_id) WHERE s.access_digest=$1 AND s.revoked_at IS NULL AND least(s.access_expiry,s.idle_expiry,s.absolute_expiry)>now()")
            .bind(crypto::digest("access", access)?.as_slice()).fetch_optional(&self.db).await?.ok_or(Error::Denied)?;
        Ok(crate::execution::Principal(principal))
    }

    /// Keeps revocation and principal changes ordered with an already admitted command.
    pub async fn financial_command(
        &self,
        access: &str,
        actor: crate::execution::Principal,
    ) -> Result<Transaction<'static, Postgres>> {
        let auth = self.authenticate(access).await?;
        let mut gate = self.db.begin().await?;
        sqlx::query("SELECT id FROM identity.users WHERE id=$1 FOR SHARE")
            .bind(auth.user)
            .fetch_one(&mut *gate)
            .await?;
        Self::confirm_session(&mut gate, auth).await?;
        let principal: Option<Uuid> =
            sqlx::query_scalar("SELECT identity.lock_financial_principal($1)")
                .bind(auth.user)
                .fetch_one(&mut *gate)
                .await?;
        if principal != Some(actor.0) {
            return Err(Error::Denied);
        }
        Ok(gate)
    }

    pub async fn watchlists(&self, auth: Authenticated) -> Result<Vec<Watchlist>> {
        Ok(sqlx::query_as(
            "SELECT id,name FROM identity.watchlist WHERE user_id=$1 ORDER BY name,id LIMIT 5",
        )
        .bind(auth.user)
        .fetch_all(&self.db)
        .await?)
    }

    pub async fn create_watchlist(&self, auth: Authenticated, name: &str) -> Result<Watchlist> {
        let name = name.trim();
        if !(1..=80).contains(&name.chars().count()) || name.chars().any(char::is_control) {
            return Err(Error::Invalid);
        }
        let mut tx = self.db.begin().await?;
        Self::lock_user(&mut tx, auth.user).await?;
        Self::confirm_session(&mut tx, auth).await?;
        let id = Uuid::new_v4();
        let inserted = sqlx::query(
            "INSERT INTO identity.watchlist(user_id,id,name)
            SELECT $1,$2,$3 WHERE (SELECT count(*) FROM identity.watchlist WHERE user_id=$1)<5
            ON CONFLICT DO NOTHING",
        )
        .bind(auth.user)
        .bind(id)
        .bind(name)
        .execute(&mut *tx)
        .await?;
        if inserted.rows_affected() == 0 {
            return Err(Error::Invalid);
        }
        tx.commit().await?;
        Ok(Watchlist {
            id,
            name: name.to_owned(),
        })
    }

    pub async fn delete_watchlist(&self, auth: Authenticated, target: Uuid) -> Result<()> {
        let mut tx = self.db.begin().await?;
        Self::lock_user(&mut tx, auth.user).await?;
        Self::confirm_session(&mut tx, auth).await?;
        sqlx::query("DELETE FROM identity.watchlist WHERE user_id=$1 AND id=$2")
            .bind(auth.user)
            .bind(target)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn watchlist_items(&self, auth: Authenticated, list: Uuid) -> Result<Vec<Uuid>> {
        Ok(sqlx::query_scalar("SELECT listing_id FROM identity.watchlist_item WHERE user_id=$1 AND watchlist_id=$2 ORDER BY listing_id LIMIT 100")
            .bind(auth.user).bind(list).fetch_all(&self.db).await?)
    }

    pub async fn set_watchlist_item(
        &self,
        auth: Authenticated,
        list: Uuid,
        listing: Uuid,
        add: bool,
    ) -> Result<()> {
        if listing.is_nil() {
            return Err(Error::Invalid);
        }
        let mut tx = self.db.begin().await?;
        Self::lock_user(&mut tx, auth.user).await?;
        Self::confirm_session(&mut tx, auth).await?;
        if add {
            let inserted = sqlx::query("INSERT INTO identity.watchlist_item(user_id,watchlist_id,listing_id)
                SELECT $1,$2,$3 WHERE EXISTS(SELECT FROM identity.watchlist WHERE user_id=$1 AND id=$2)
                AND (SELECT count(*) FROM identity.watchlist_item WHERE user_id=$1 AND watchlist_id=$2)<100
                ON CONFLICT DO NOTHING").bind(auth.user).bind(list).bind(listing).execute(&mut *tx).await?;
            if inserted.rows_affected() != 1 {
                return Err(Error::Denied);
            }
        } else {
            sqlx::query("DELETE FROM identity.watchlist_item WHERE user_id=$1 AND watchlist_id=$2 AND listing_id=$3")
                .bind(auth.user).bind(list).bind(listing).execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(())
    }
}

pub struct Mail {
    pub id: Uuid,
    pub address: String,
    pub event: String,
    pub code: Option<zeroize::Zeroizing<String>>,
}

/// A sender must deduplicate by message ID when the delivery provider supports it.
pub trait MailDelivery: Send + Sync {
    fn send(&self, mail: Mail) -> impl Future<Output = Result<()>> + Send;
}

/// Bounded at-least-once email dispatch, run with the separate delivery role.
pub async fn deliver_one(
    db: &PgPool,
    keys: &Keyring,
    delivery: &impl MailDelivery,
) -> Result<bool> {
    let mut tx = db.begin().await?;
    type Pending = (Uuid, String, String, Option<Vec<u8>>);
    let Some((id, address, event, sealed)): Option<Pending> = sqlx::query_as("SELECT id,address,event,sealed FROM identity.email_outbox WHERE delivered_at IS NULL AND expires_at>now() ORDER BY created_at,id LIMIT 1 FOR UPDATE SKIP LOCKED")
        .fetch_optional(&mut *tx).await? else { return Ok(false) };
    let code = sealed
        .as_deref()
        .map(|sealed| {
            let bytes = keys.open("mail", id, sealed)?;
            Ok::<_, Error>(zeroize::Zeroizing::new(
                std::str::from_utf8(&bytes)
                    .map_err(|_| Error::Unavailable)?
                    .to_owned(),
            ))
        })
        .transpose()?;
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        delivery.send(Mail {
            id,
            address,
            event,
            code,
        }),
    )
    .await
    .map_err(|_| Error::Unavailable)??;
    sqlx::query("UPDATE identity.email_outbox SET delivered_at=now(),sealed=NULL WHERE id=$1")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(true)
}
