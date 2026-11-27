use super::*;
use sqlx::{Connection, PgConnection, postgres::PgPoolOptions};
use std::{
    sync::{Arc, Mutex},
    time::Instant,
};
use totp_rs::Totp;
use zeroize::Zeroizing;

const ADDRESS: &str = "parity-test@example.test";
const PASSWORD: &str = "beyond the salt and copper";
const OTHER_PASSWORD: &str = "another long test passphrase";

#[derive(Default)]
struct Mailbox(Mutex<Vec<Mail>>);

impl MailDelivery for Mailbox {
    async fn send(&self, mail: Mail) -> Result<()> {
        self.0.lock().unwrap().push(mail);
        Ok(())
    }
}

async fn get_code(
    deliver: &PgPool,
    address: &str,
    event: &str,
    mailbox: &Mailbox,
) -> Zeroizing<String> {
    while deliver_one(deliver, &keys(), mailbox).await.unwrap() {}
    let mut received = mailbox.0.lock().unwrap();
    received
        .iter_mut()
        .rev()
        .find(|m| m.address == address && m.event == event && m.code.is_some())
        .unwrap()
        .code
        .take()
        .unwrap()
}

fn keys() -> Keyring {
    Keyring::new(1, [(1, [17; 32])]).unwrap()
}

fn service(pool: PgPool) -> Identity {
    Identity::new(
        pool,
        keys(),
        Passwords::new(2, "correct horse battery staple").unwrap(),
        Policy::default(),
    )
    .unwrap()
}

fn otp(setup: &Enrollment, relative: i64) -> String {
    let now = Utc::now().timestamp();
    Totp::from_url(&setup.setup_uri)
        .unwrap()
        .generate((now + relative * 30) as u64)
        .to_string()
}

fn report(name: &str, times: &mut [f64]) {
    times.sort_by(f64::total_cmp);
    let p = |pct: f64| times[((times.len() as f64 * pct).ceil() as usize).saturating_sub(1)];
    println!(
        "{name} n={} p50_ms={:.3} p95_ms={:.3} p99_ms={:.3} mean_ms={:.3}",
        times.len(),
        p(0.5),
        p(0.95),
        p(0.99),
        times.iter().sum::<f64>() / times.len() as f64
    );
}

#[tokio::test]
#[ignore = "requires the local identity pilot binary and loopback certificate"]
async fn pilot_http() {
    use serde_json::{Value, json};
    use std::{
        net::TcpListener,
        process::{Child, Command, Stdio},
        time::Duration,
    };

    struct Server(Child);
    impl Drop for Server {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    let options: sqlx::postgres::PgConnectOptions = std::env::var("PARITY_TEST_DATABASE_URL")
        .expect("isolated PostgreSQL fixture")
        .parse()
        .unwrap();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    migrate_isolated(&mut admin).await.unwrap();
    let password = crypto::token().unwrap();
    sqlx::raw_sql(&format!("CREATE ROLE parity_test_identity LOGIN PASSWORD '{password}'; GRANT parity_identity TO parity_test_identity"))
        .execute(&mut admin).await.unwrap();
    let db = format!(
        "postgresql://parity_test_identity:{password}@127.0.0.1:{}/{}",
        options.get_port(),
        options.get_database().unwrap()
    );
    let pilot = std::env::var("PARITY_IDENTITY_PILOT_BIN").expect("identity pilot binary path");
    let cert = std::env::var("PARITY_IDENTITY_PILOT_CERT").expect("loopback certificate");
    let key = std::env::var("PARITY_IDENTITY_PILOT_KEY").expect("loopback private key path");
    let ca = std::env::var("PARITY_IDENTITY_PILOT_CA").unwrap_or_else(|_| cert.clone());
    let folder = tempfile::tempdir().unwrap();
    let blocklist = folder.path().join("local-blocklist.txt");
    std::fs::write(&blocklist, "correct horse battery staple").unwrap();
    let emulator = std::env::var("PARITY_IDENTITY_PILOT_EMULATOR").ok();
    let addr = TcpListener::bind(match emulator {
        Some(_) => "127.0.0.1:8794",
        None => "127.0.0.1:0",
    })
    .unwrap()
    .local_addr()
    .unwrap();
    let command = &mut Command::new(pilot);
    command
        .args([
            "identity",
            "--listen",
            &addr.to_string(),
            "--cert",
            &cert,
            "--key",
            &key,
            "--password-blocklist",
            blocklist.to_str().unwrap(),
            "--tls-diagnostics",
        ])
        .env("PARITY_IDENTITY_DATABASE_URL", db)
        .env(
            "PARITY_IDENTITY_KEYS",
            format!("1:{}", hex::encode([17; 32])),
        )
        .env_remove("PARITY_GOOGLE_WEB_CLIENT_ID")
        .stdin(Stdio::null());
    if std::env::var_os("PARITY_IDENTITY_PILOT_HYBRID").is_some() {
        command.arg("--hybrid-tls");
    }
    let mut server = Server(command.spawn().unwrap());
    let origin = format!("https://localhost:{}", addr.port());
    let _ = rustls::crypto::ring::default_provider().install_default();
    let client = reqwest::Client::builder()
        .no_proxy()
        .tls_certs_only([reqwest::Certificate::from_pem(&std::fs::read(&ca).unwrap()).unwrap()])
        .resolve("localhost", addr)
        .pool_idle_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let post = |operation: &'static str, json: Value, credential: Option<&str>| {
        let mut request = client
            .post(format!("{origin}/v1/identity/{operation}"))
            .header("Content-Type", "application/json")
            .body(json.to_string());
        if let Some(token) = credential {
            request = request.bearer_auth(token);
        }
        async move {
            let reply = request.send().await?;
            assert_eq!(reply.headers()["cache-control"], "no-store");
            let status = reply.status().as_u16();
            let json = serde_json::from_slice::<Value>(&reply.bytes().await?).unwrap();
            Ok::<_, reqwest::Error>((status, json))
        }
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match post("status", json!({}), None).await {
            Ok(result) => {
                assert_eq!(result, (401, json!({"error":"denied"})));
                break;
            }
            Err(error) => assert!(
                Instant::now() < deadline && server.0.try_wait().unwrap().is_none(),
                "identity pilot failed readiness probe: {error:?}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    if let Ok(openssl) = std::env::var("PARITY_IDENTITY_PILOT_OPENSSL") {
        let groups = if std::env::var_os("PARITY_IDENTITY_PILOT_HYBRID").is_some() {
            &["X25519MLKEM768", "X25519"][..]
        } else {
            &["X25519"][..]
        };
        for group in groups {
            let result = Command::new(&openssl)
                .args([
                    "s_client",
                    "-connect",
                    &addr.to_string(),
                    "-servername",
                    "localhost",
                    "-verify_hostname",
                    "localhost",
                    "-verify_return_error",
                    "-CAfile",
                    &ca,
                    "-tls1_3",
                    "-groups",
                    group,
                    "-brief",
                ])
                .stdin(Stdio::null())
                .output()
                .unwrap();
            let diagnostics = String::from_utf8_lossy(&result.stderr);
            let verified = diagnostics
                .lines()
                .find(|line| line.starts_with("Verification: OK"));
            let negotiated = diagnostics.lines().find_map(|line| {
                line.strip_prefix("Negotiated TLS1.3 group: ")
                    .or_else(|| line.strip_prefix("Peer Temp Key: "))
                    .and_then(|value| value.split([',', ' ']).next())
            });
            assert!(
                result.status.success()
                    && verified.is_some()
                    && negotiated.is_some_and(|name| name.eq_ignore_ascii_case(group)),
                "TLS peer failed verification or negotiated an unexpected group: {diagnostics}"
            );
            println!("openssl negotiated_tls13_group={}", negotiated.unwrap());
        }
    }
    if let Some(serial) = emulator {
        probe_android(&serial);
    }
    let fake_fixture = client
        .post(format!("{origin}/v1/identity/status"))
        .header("X-Fixture-Session", "synthetic-test")
        .header("Content-Type", "application/json")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(fake_fixture.status().as_u16(), 401);
    let deliver = PgPoolOptions::new()
        .after_connect(|db, _| {
            Box::pin(async move {
                sqlx::query("SET ROLE parity_identity_delivery")
                    .execute(db)
                    .await?;
                Ok(())
            })
        })
        .connect_with(options)
        .await
        .unwrap();
    let mailbox = Mailbox::default();
    let accepted = post("register", json!({"email": ADDRESS}), None)
        .await
        .unwrap();
    assert_eq!(accepted.0, 200);
    let email = get_code(&deliver, ADDRESS, "register", &mailbox).await;
    let registered = post(
        "verify",
        json!({"challenge": email.as_str(), "password": PASSWORD}),
        None,
    )
    .await
    .unwrap();
    assert_eq!(registered.0, 200);
    assert_eq!(registered.1["next"], "enroll");
    assert_eq!(
        post("register", json!({"email": ADDRESS}), None)
            .await
            .unwrap(),
        accepted
    );
    let unknown = post("reset", json!({"email":"absent@example.test"}), None)
        .await
        .unwrap();
    assert_eq!(
        post("reset", json!({"email": ADDRESS}), None)
            .await
            .unwrap(),
        unknown
    );
    let started = post(
        "mfa-start",
        json!({"challenge": registered.1["challenge"]}),
        None,
    )
    .await
    .unwrap();
    assert_eq!(started.0, 200);
    let setup = Totp::from_url(started.1["setup_uri"].as_str().unwrap()).unwrap();
    let code = setup.generate(Utc::now().timestamp() as u64).to_string();
    let full = post(
        "mfa-confirm",
        json!({"challenge": started.1["challenge"], "code":code, "device":"HTTPS fixture"}),
        None,
    )
    .await
    .unwrap();
    assert_eq!(full.0, 200);
    let bearer = full.1["tokens"]["access"].as_str().unwrap();
    let status = post("status", json!({}), Some(bearer)).await.unwrap();
    assert_eq!(status.0, 200);
    assert_eq!(status.1["mfa"], true);
    let mut authorized = vec![];
    for _ in 0..40 {
        let start = Instant::now();
        assert_eq!(
            post("status", json!({}), Some(bearer)).await.unwrap().0,
            200
        );
        authorized.push(start.elapsed().as_secs_f64() * 1000.);
    }
    report("authorized_https_status", &mut authorized);
    assert_eq!(
        post(
            "watchlist-create",
            json!({"name":"HTTP fixture"}),
            Some(bearer)
        )
        .await
        .unwrap()
        .0,
        200
    );
    assert_eq!(
        post("devices", json!({}), Some(bearer)).await.unwrap().1["devices"][0]["current"],
        true
    );
    let known = post(
        "login",
        json!({"email": ADDRESS, "password": OTHER_PASSWORD}),
        None,
    )
    .await
    .unwrap();
    let absent = post(
        "login",
        json!({"email": "absent@example.test", "password": OTHER_PASSWORD}),
        None,
    )
    .await
    .unwrap();
    assert_eq!(known, absent);
    for _ in 0..7 {
        let found = post(
            "login",
            json!({"email": ADDRESS, "password": OTHER_PASSWORD}),
            None,
        )
        .await
        .unwrap();
        assert_eq!(found, known);
    }
    assert_eq!(
        post(
            "login",
            json!({"email": ADDRESS, "password": PASSWORD}),
            None
        )
        .await
        .unwrap()
        .0,
        429
    );
    assert_eq!(
        post("status", json!({"user_id":Uuid::new_v4()}), Some(bearer))
            .await
            .unwrap()
            .0,
        400
    );
    assert_eq!(
        post("logout", json!({}), Some(bearer)).await.unwrap().0,
        200
    );
    assert_eq!(
        post("status", json!({}), Some(bearer)).await.unwrap().0,
        401
    );
}

fn probe_android(serial: &str) {
    assert!(
        serial.starts_with("emulator-"),
        "device probe is restricted to an emulator"
    );
    let adb = std::env::var("PARITY_IDENTITY_PILOT_ADB").unwrap_or_else(|_| "adb".into());
    println!("android_identity_instrumentation_start");
    let instrumentation = std::process::Command::new(adb)
        .args([
            "-s",
            serial,
            "shell",
            "am",
            "instrument",
            "-w",
            "-r",
            "-e",
            "class",
            "dev.parity.mobile.IdentityIntegrationTest",
            "dev.parity.mobile.identity.debug.test/androidx.test.runner.AndroidJUnitRunner",
        ])
        .output()
        .unwrap();
    let output = String::from_utf8_lossy(&instrumentation.stdout);
    println!("{output}");
    assert!(
        instrumentation.status.success()
            && output.contains("OK (2 tests)")
            && !output.contains("ASSUMPTION_FAILURE")
    );
}

#[test]
fn encrypted_record_binds_owner_purpose_and_version() {
    let user = Uuid::new_v4();
    let sealed = keys().seal("totp", user, b"fixture secret").unwrap();
    let rotated = Keyring::new(2, [(1, [17; 32]), (2, [18; 32])]).unwrap();
    assert_eq!(
        &**rotated.open("totp", user, &sealed).unwrap(),
        b"fixture secret"
    );
    assert!(rotated.open("mail", user, &sealed).is_err());
    assert!(rotated.open("totp", Uuid::new_v4(), &sealed).is_err());
    let mut changed = sealed;
    changed[20] ^= 1;
    assert!(rotated.open("totp", user, &changed).is_err());
    assert_eq!(
        rotated.seal("totp", user, b"fixture secret").unwrap()[..4],
        [0, 0, 0, 2]
    );
}

#[tokio::test]
#[ignore = "run against scripts/test-db.ps1 -Identity"]
async fn durable_identity() {
    let url = std::env::var("PARITY_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    let options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
    assert_eq!(options.get_host(), "127.0.0.1");
    assert!(options.get_database().unwrap().starts_with("parity_test_"));
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    migrate_isolated(&mut admin).await.unwrap();
    let pool_for = |statement| {
        PgPoolOptions::new()
            .max_connections(8)
            .after_connect(move |db, _| {
                Box::pin(async move {
                    sqlx::query(statement).execute(db).await?;
                    Ok(())
                })
            })
            .connect_with(options.clone())
    };
    let worker = pool_for("SET ROLE parity_identity").await.unwrap();
    let deliver = pool_for("SET ROLE parity_identity_delivery").await.unwrap();
    let identity = Arc::new(service(worker.clone()));
    let mailbox = Mailbox::default();

    identity.request_email(ADDRESS, false).await.unwrap();
    let first_code = get_code(&deliver, ADDRESS, "register", &mailbox).await;
    identity
        .request_email(" PARITY-TEST@EXAMPLE.TEST ", false)
        .await
        .unwrap();
    let second_code = get_code(&deliver, ADDRESS, "register", &mailbox).await;
    assert!(matches!(
        identity.login(ADDRESS, PASSWORD.into()).await,
        Err(Error::Denied)
    ));
    assert!(matches!(
        identity
            .verify_email(&first_code, "correct horse battery staple".into(), false)
            .await,
        Err(Error::Invalid)
    ));
    let (left, right) = tokio::join!(
        identity.verify_email(&first_code, PASSWORD.into(), false),
        identity.verify_email(&second_code, PASSWORD.into(), false),
    );
    let primary = match (left, right) {
        (Ok(Some(primary)), Err(Error::Denied)) | (Err(Error::Denied), Ok(Some(primary))) => {
            primary
        }
        _ => panic!("exactly one registration must commit"),
    };
    assert!(matches!(primary.next, Next::Enroll));
    assert!(matches!(
        identity.authenticate(&primary.challenge).await,
        Err(Error::Denied)
    ));
    assert!(matches!(
        identity
            .finish_login(&primary.challenge, "000000", "fixture")
            .await,
        Err(Error::Denied)
    ));
    let setup = identity.start_mfa(&primary.challenge, false).await.unwrap();
    let created = identity
        .confirm_mfa(&setup.challenge, &otp(&setup, -1), "Fixture 1")
        .await
        .unwrap();
    let auth = identity.authenticate(&created.tokens.access).await.unwrap();
    assert!(identity.security_status(auth).await.unwrap().mfa);
    assert!(matches!(
        identity.financial_principal(&created.tokens.access).await,
        Err(Error::Denied)
    ));
    let provisioned = Uuid::new_v4();
    sqlx::query("INSERT INTO identity.financial_principal(user_id,principal_id) VALUES($1,$2)")
        .bind(auth.user())
        .bind(provisioned)
        .execute(&mut admin)
        .await
        .unwrap();
    assert_eq!(
        identity
            .financial_principal(&created.tokens.access)
            .await
            .unwrap()
            .0,
        provisioned
    );
    assert!(
        sqlx::query("UPDATE identity.audit SET event='edited'")
            .execute(&worker)
            .await
            .is_err()
    );
    assert!(
        sqlx::query("SELECT address FROM identity.email_outbox")
            .fetch_all(&worker)
            .await
            .is_err()
    );
    assert!(
        sqlx::query("DELETE FROM identity.financial_principal")
            .execute(&worker)
            .await
            .is_err()
    );

    let second = identity.login(ADDRESS, PASSWORD.into()).await.unwrap();
    let code = otp(&setup, 0);
    assert!(matches!(
        identity.finish_login(&second.challenge, &code, "").await,
        Err(Error::Invalid)
    ));
    let second = identity
        .finish_login(&second.challenge, &code, "Fixture 2")
        .await
        .unwrap();
    let retry = identity.login(ADDRESS, PASSWORD.into()).await.unwrap();
    assert!(matches!(
        identity
            .finish_login(&retry.challenge, &code, "Fixture 3")
            .await,
        Err(Error::Denied)
    ));
    assert_eq!(identity.devices(auth).await.unwrap().len(), 2);

    let mut lease = financial::PrivateLease::start(
        identity.clone(),
        Zeroizing::new(created.tokens.access.clone()),
        move |actor| async move {
            if actor.0 == provisioned {
                Ok(())
            } else {
                Err(Error::Denied)
            }
        },
    )
    .await
    .unwrap();
    let rotation = Instant::now();
    let (left, right) = tokio::join!(
        identity.refresh(&created.tokens.refresh),
        identity.refresh(&created.tokens.refresh)
    );
    let new = match (left, right) {
        (Ok(new), Err(Error::Denied)) | (Err(Error::Denied), Ok(new)) => new,
        _ => panic!("one rotation must commit and its replay must revoke the family"),
    };
    assert!(matches!(
        identity.authenticate(&new.access).await,
        Err(Error::Denied)
    ));
    assert!(matches!(
        identity.refresh(&new.refresh).await,
        Err(Error::Denied)
    ));
    lease.revoked().await;
    assert!(!lease.valid());
    println!(
        "private_lease_revocation_elapsed_ms={:.3}",
        rotation.elapsed().as_secs_f64() * 1000.0
    );

    let lost = identity.refresh(&second.refresh).await.unwrap();
    let reopened = service(worker.clone());
    assert!(matches!(
        reopened.refresh(&second.refresh).await,
        Err(Error::Denied)
    ));
    assert!(matches!(
        reopened.authenticate(&lost.access).await,
        Err(Error::Denied)
    ));

    identity.request_email(ADDRESS, true).await.unwrap();
    let reset = get_code(&deliver, ADDRESS, "reset", &mailbox).await;
    assert!(
        identity
            .verify_email(&reset, OTHER_PASSWORD.into(), true)
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        identity
            .verify_email(&reset, OTHER_PASSWORD.into(), true)
            .await,
        Err(Error::Denied)
    ));
    assert!(matches!(
        identity.login(ADDRESS, PASSWORD.into()).await,
        Err(Error::Denied)
    ));
    let updated = identity
        .login(ADDRESS, OTHER_PASSWORD.into())
        .await
        .unwrap();
    assert!(matches!(updated.next, Next::Totp));
    assert!(matches!(
        identity.start_mfa(&updated.challenge, false).await,
        Err(Error::Denied)
    ));

    let recovery = identity
        .recover(&updated.challenge, &created.recovery_codes[0])
        .await
        .unwrap();
    assert!(matches!(
        identity.authenticate(&recovery.challenge).await,
        Err(Error::Denied)
    ));
    let replay = identity
        .login(ADDRESS, OTHER_PASSWORD.into())
        .await
        .unwrap();
    assert!(matches!(
        identity
            .recover(&replay.challenge, &created.recovery_codes[0])
            .await,
        Err(Error::Denied)
    ));
    let replacement = identity.start_mfa(&recovery.challenge, true).await.unwrap();
    let restored = identity
        .confirm_mfa(&replacement.challenge, &otp(&replacement, 0), "Recovered")
        .await
        .unwrap();
    let replay = identity
        .login(ADDRESS, OTHER_PASSWORD.into())
        .await
        .unwrap();
    assert!(matches!(
        identity
            .recover(&replay.challenge, &created.recovery_codes[1])
            .await,
        Err(Error::Denied)
    ));
    assert_ne!(restored.recovery_codes, created.recovery_codes);
    let active = identity
        .authenticate(&restored.tokens.access)
        .await
        .unwrap();
    assert_eq!(active.user(), auth.user());
    let owned = identity
        .create_watchlist(active, "Private Basket")
        .await
        .unwrap();
    let signer = super::google::fixtures::Signer::new();
    let google = signer.provider().await;
    let nonce = identity.google_nonce(None).await.unwrap();
    let mut colliding = signer.claims(&nonce.challenge, ADDRESS, "unlinked-collision");
    colliding["hd"] = serde_json::json!("example.test");
    assert!(matches!(
        identity
            .google_login(&google, &nonce.challenge, &signer.sign(&colliding))
            .await,
        Err(Error::Denied)
    ));
    let google_nonce = identity.google_nonce(None).await.unwrap();
    let google_signup = signer.sign(&signer.claims(
        &google_nonce.challenge,
        "offline-parity-user@gmail.com",
        "google-new",
    ));
    let google_primary = identity
        .google_login(&google, &google_nonce.challenge, &google_signup)
        .await
        .unwrap();
    assert!(matches!(
        identity
            .google_login(&google, &google_nonce.challenge, &google_signup)
            .await,
        Err(Error::Denied)
    ));
    let google_setup = identity
        .start_mfa(&google_primary.challenge, false)
        .await
        .unwrap();
    let google_session = identity
        .confirm_mfa(
            &google_setup.challenge,
            &otp(&google_setup, -1),
            "Google fixture",
        )
        .await
        .unwrap();
    let google_auth = identity
        .authenticate(&google_session.tokens.access)
        .await
        .unwrap();
    assert_ne!(google_auth.user(), active.user());
    assert!(identity.watchlists(google_auth).await.unwrap().is_empty());
    identity
        .delete_watchlist(google_auth, owned.id)
        .await
        .unwrap();
    assert_eq!(identity.watchlists(active).await.unwrap()[0].id, owned.id);
    let target = identity.devices(active).await.unwrap()[0].id;
    identity.revoke(google_auth, Some(target)).await.unwrap();
    assert!(identity.authenticate(&restored.tokens.access).await.is_ok());
    assert!(matches!(
        identity
            .financial_principal(&google_session.tokens.access)
            .await,
        Err(Error::Denied)
    ));
    assert!(matches!(
        identity
            .google_unlink(google_auth, &otp(&google_setup, 0))
            .await,
        Err(Error::Denied)
    ));
    let returning_nonce = identity.google_nonce(None).await.unwrap();
    let returning = signer.sign(&signer.claims(
        &returning_nonce.challenge,
        "changed-parity-user@gmail.com",
        "google-new",
    ));
    let returning = identity
        .google_login(&google, &returning_nonce.challenge, &returning)
        .await
        .unwrap();
    assert!(matches!(returning.next, Next::Totp));
    let unauthorized = identity.google_nonce(Some(google_auth)).await.unwrap();
    let unauthorized_assertion = signer.sign(&signer.claims(
        &unauthorized.challenge,
        "offline-parity-user@gmail.com",
        "google-new",
    ));
    assert!(matches!(
        identity
            .google_link(
                active,
                &google,
                &unauthorized.challenge,
                &unauthorized_assertion,
                &otp(&replacement, 1)
            )
            .await,
        Err(Error::Denied)
    ));
    let mut access = vec![];
    for _ in 0..1000 {
        let start = Instant::now();
        identity
            .authenticate(&restored.tokens.access)
            .await
            .unwrap();
        access.push(start.elapsed().as_secs_f64() * 1000.);
    }
    report("authoritative_access", &mut access);
    let count = if cfg!(debug_assertions) { 3 } else { 40 };
    let mut login = vec![];
    let mut hash = vec![];
    for _ in 0..count {
        let start = Instant::now();
        identity
            .login(ADDRESS, OTHER_PASSWORD.into())
            .await
            .unwrap();
        login.push(start.elapsed().as_secs_f64() * 1000.);
        let start = Instant::now();
        identity
            .passwords
            .create(OTHER_PASSWORD.into())
            .await
            .unwrap();
        hash.push(start.elapsed().as_secs_f64() * 1000.);
    }
    report("primary_login", &mut login);
    report("argon2id", &mut hash);
    let mut rotated = google_session.tokens;
    let mut refresh = vec![];
    for _ in 0..100 {
        let start = Instant::now();
        rotated = identity.refresh(&rotated.refresh).await.unwrap();
        refresh.push(start.elapsed().as_secs_f64() * 1000.);
    }
    report("transactional_refresh", &mut refresh);
    sqlx::query(
        "UPDATE identity.session SET access_expiry=now()-interval '1 second' WHERE user_id=$1",
    )
    .bind(auth.user())
    .execute(&mut admin)
    .await
    .unwrap();
    assert!(matches!(
        identity.authenticate(&restored.tokens.access).await,
        Err(Error::Denied)
    ));
    let changed = identity.refresh(&restored.tokens.refresh).await.unwrap();
    let same_user = identity.authenticate(&changed.access).await.unwrap();
    let first = identity.google_nonce(Some(same_user)).await.unwrap();
    let second = identity.google_nonce(Some(same_user)).await.unwrap();
    let token = |nonce| {
        signer.sign(&signer.claims(
            nonce,
            "parity-link-verified@gmail.com",
            "new-linkable-subject",
        ))
    };
    let first_assertion = token(&first.challenge);
    let second_assertion = token(&second.challenge);
    let fresh = otp(&replacement, 1);
    let (left, right) = tokio::join!(
        identity.google_link(
            same_user,
            &google,
            &first.challenge,
            &first_assertion,
            &fresh
        ),
        identity.google_link(
            same_user,
            &google,
            &second.challenge,
            &second_assertion,
            &fresh
        ),
    );
    assert!(matches!(
        (left, right),
        (Ok(()), Err(Error::Denied)) | (Err(Error::Denied), Ok(()))
    ));
    assert!(matches!(
        identity.refresh(&changed.refresh).await,
        Err(Error::Denied)
    ));
    let linked = identity.google_nonce(None).await.unwrap();
    assert!(matches!(
        identity
            .google_login(&google, &linked.challenge, &token(&linked.challenge))
            .await
            .unwrap()
            .next,
        Next::Totp
    ));
}
