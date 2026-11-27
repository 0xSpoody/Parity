use parity_db::{
    gateway::transport,
    identity::{Keyring, Mail, MailDelivery, Result, deliver_one},
};
use serde_json::{Value, json};
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use std::{
    io::Write,
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio_tungstenite::{
    Connector, connect_async_tls_with_config, tungstenite::client::IntoClientRequest,
};
use uuid::Uuid;

#[derive(Default)]
struct Mailbox(Mutex<Option<String>>);

impl MailDelivery for Mailbox {
    async fn send(&self, mail: Mail) -> Result<()> {
        if let Some(code) = mail.code {
            *self.0.lock().unwrap() = Some(code.to_string());
        }
        Ok(())
    }
}

struct Pilot {
    http: reqwest::Client,
    delivery: PgPool,
    authority: PgPool,
    identity: PgPool,
    keys: Keyring,
}

impl Pilot {
    async fn send(&self, path: &str, token: &str, payload: Option<Value>) -> (u16, Value) {
        let id = Uuid::new_v4();
        let url = format!("https://localhost:8794{path}");
        let mut request = if let Some(document) = payload {
            let body = if path == "/mobile/v1/execution" {
                json!({"version":1,"request_id":id,"request":document})
            } else {
                document
            };
            self.http
                .post(&url)
                .header("Content-Type", "application/json")
                .body(body.to_string())
        } else {
            self.http.get(&url)
        };
        request = request.header("X-Request-ID", id.to_string());
        if !token.is_empty() {
            request = request.bearer_auth(token);
        }
        let reply = request.send().await.unwrap();
        let status = reply.status().as_u16();
        (
            status,
            serde_json::from_slice(&reply.bytes().await.unwrap()).unwrap(),
        )
    }

    async fn identity(&self, operation: &str, token: &str, payload: Value) -> Value {
        let (status, reply) = self
            .send(&format!("/v1/identity/{operation}"), token, Some(payload))
            .await;
        assert_eq!(status, 200, "{operation}");
        reply
    }

    async fn exec(&self, token: &str, payload: Value) -> Value {
        let operation = payload["operation"].to_string();
        let (status, reply) = self
            .send("/mobile/v1/execution", token, Some(payload))
            .await;
        assert_eq!(status, 200, "{operation}: {}", reply["data"]["error"]);
        reply["data"].clone()
    }

    async fn register(&self, email: &str, principal: Option<Uuid>) -> Value {
        self.identity("register", "", json!({"email":email})).await;
        let mailbox = Mailbox::default();
        while deliver_one(&self.delivery, &self.keys, &mailbox)
            .await
            .unwrap()
        {}
        let confirmation = mailbox.0.lock().unwrap().take().unwrap();
        let primary = self
            .identity(
                "verify",
                "",
                json!({"challenge":confirmation,"password":"several fixture security words"}),
            )
            .await;
        let enrollment = self
            .identity("mfa-start", "", json!({"challenge":primary["challenge"]}))
            .await;
        let generator = totp_rs::Totp::from_url(enrollment["setup_uri"].as_str().unwrap()).unwrap();
        let code = generator
            .generate(chrono::Utc::now().timestamp() as u64)
            .to_string();
        let result = self.identity("mfa-confirm", "", json!({"challenge":enrollment["challenge"],"code":code,"device":"Integration fixture"})).await;
        if let Some(principal) = principal {
            let changed = sqlx::query("INSERT INTO identity.financial_principal(user_id,principal_id) SELECT user_id,$1 FROM identity.email WHERE address=$2")
                .bind(principal).bind(email).execute(&self.identity).await.unwrap();
            assert_eq!(changed.rows_affected(), 1);
        }
        result["tokens"].clone()
    }

    async fn portfolio(&self, token: &str, query: Value) -> Value {
        self.exec(token, json!({"operation":"portfolio","query":query}))
            .await
    }
}

#[tokio::test]
#[ignore = "use scripts/run-mobile-fixture.ps1 -Execution -VerifyIdentity"]
async fn financial_authority_over_tls() {
    use futures_util::{SinkExt, StreamExt};
    use prost::Message as _;
    use tokio_tungstenite::tungstenite::Message;

    let cert = std::env::var("PARITY_SECURITY_TEST_CA").unwrap();
    let options = |name| {
        let options: PgConnectOptions = std::env::var(name).unwrap().parse().unwrap();
        assert_eq!(options.get_host(), "127.0.0.1");
        assert_eq!(options.get_username(), "parity_test_admin");
        assert!(options.get_database().unwrap().starts_with("parity_test_"));
        options
    };
    let authority = PgPool::connect_with(options("PARITY_MOBILE_TEST_DATABASE_URL"))
        .await
        .unwrap();
    let identity = PgPool::connect_with(options("PARITY_IDENTITY_MIGRATION_URL"))
        .await
        .unwrap();
    let delivery = PgPoolOptions::new()
        .after_connect(|db, _| {
            Box::pin(async move {
                sqlx::query("SET ROLE parity_identity_delivery")
                    .execute(db)
                    .await?;
                Ok(())
            })
        })
        .connect_with(options("PARITY_IDENTITY_MIGRATION_URL"))
        .await
        .unwrap();
    let keys = std::env::var("PARITY_IDENTITY_KEYS").unwrap();
    let keys = Keyring::new(
        1,
        [(
            1,
            hex::decode(keys.strip_prefix("1:").unwrap())
                .unwrap()
                .try_into()
                .unwrap(),
        )],
    )
    .unwrap();
    let _ = rustls::crypto::ring::default_provider().install_default();
    let http = reqwest::Client::builder()
        .no_proxy()
        .tls_certs_only([reqwest::Certificate::from_pem(&std::fs::read(&cert).unwrap()).unwrap()])
        .pool_idle_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(6))
        .build()
        .unwrap();
    let pilot = Pilot {
        http,
        delivery,
        authority,
        identity,
        keys,
    };
    let alice_tokens = pilot
        .register("financial-a@example.test", Some(Uuid::from_u128(31)))
        .await;
    let bob_tokens = pilot
        .register("financial-b@example.test", Some(Uuid::from_u128(32)))
        .await;
    let outsider = pilot.register("unmapped@example.test", None).await;
    let token = |document: &Value| document["access"].as_str().unwrap().to_owned();
    let alice = token(&alice_tokens);
    let bob = token(&bob_tokens);
    let fixture = "parity-android-disposable-fixture-session-v1";
    for invalid in ["", fixture, &token(&outsider)] {
        assert!(matches!(
            pilot.send("/mobile/v1/health", invalid, None).await.0,
            401 | 403
        ));
    }
    assert_eq!(
        pilot
            .send(
                "/mobile/v1/execution",
                &alice,
                Some(json!({"operation":"login","slot":1}))
            )
            .await
            .0,
        403
    );
    let alice_view = pilot.portfolio(&alice, json!({"kind":"snapshot"})).await;
    let bob_view = pilot.portfolio(&bob, json!({"kind":"snapshot"})).await;
    assert_ne!(alice_view["account"], bob_view["account"]);
    let holding = pilot
        .portfolio(
            &alice,
            json!({"kind":"holdings","revision":alice_view["revision"]}),
        )
        .await;
    assert_eq!(holding["rows"][0]["quantity"]["coefficient"], "25");
    assert!(
        pilot
            .portfolio(
                &bob,
                json!({"kind":"holdings","revision":bob_view["revision"]})
            )
            .await["rows"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(pilot.send("/mobile/v1/execution", &bob, Some(json!({"operation":"portfolio","account":alice_view["account"],"query":{"kind":"snapshot"}}))).await.0, 400);
    pilot.portfolio(&alice, json!({"kind":"analytics"})).await;
    let watchlist = pilot
        .identity("watchlist-create", &alice, json!({"name":"Alice only"}))
        .await;
    pilot
        .identity("watchlist-delete", &bob, json!({"target":watchlist["id"]}))
        .await;
    assert_eq!(
        pilot.identity("watchlists", &alice, json!({})).await["watchlists"][0]["id"],
        watchlist["id"]
    );
    assert_eq!(
        pilot.identity("watchlists", &bob, json!({})).await["watchlists"],
        json!([])
    );

    let (status, route) = pilot
        .send("/mobile/v1/search?q=currency-option", &alice, None)
        .await;
    assert_eq!(status, 200);
    let row = route["data"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["symbol"] == "SYN-CURRENCY-OPTION")
        .expect("execution-granted currency option");
    let health = pilot.send("/mobile/v1/health", &alice, None).await.1["data"].clone();
    let listing = &row["listing"];
    let instrument = &row["instrument"];
    let chart_path = format!(
        "/mobile/v1/charts/{}?listing={}&frame=5&limit=1",
        instrument.as_str().unwrap(),
        listing.as_str().unwrap()
    );
    let (status, chart) = pilot.send(&chart_path, &alice, None).await;
    assert_eq!(status, 200);
    assert_eq!(chart["data"]["series"]["listing"], *listing);
    assert_eq!(pilot.send(&chart_path, fixture, None).await.0, 403);
    for (access, view) in [(&alice, &alice_view), (&bob, &bob_view)] {
        let account = pilot
            .exec(access, json!({"operation":"account","listing":listing}))
            .await;
        assert_eq!(account["account"], view["account"]);
        assert!(account["positions"].is_array());
    }
    let watchlist_url = format!(
        "/mobile/v1/watchlists/{}",
        watchlist["id"].as_str().unwrap()
    );
    let (status, items) = pilot
        .send(
            &watchlist_url,
            &alice,
            Some(json!({"listing":listing,"add":true})),
        )
        .await;
    assert_eq!(status, 200);
    assert_eq!(items["data"]["rows"][0]["listing"], *listing);
    assert_eq!(
        pilot.send(&watchlist_url, &bob, None).await.1["data"]["rows"],
        json!([])
    );
    assert_eq!(
        pilot
            .send(
                &watchlist_url,
                &bob,
                Some(json!({"listing":listing,"add":true}))
            )
            .await
            .0,
        403
    );
    let ticket = pilot
        .exec(
            &alice,
            json!({"operation":"ticket","listing":listing,"instrument":instrument}),
        )
        .await;
    assert_eq!(ticket["quantity_scale"], 1);
    let order = pilot.exec(&alice, json!({"operation":"mutate","key":Uuid::new_v4(),"generation":health["generation"],
        "action":{"kind":"place","listing":listing,"instrument":instrument,"publication":ticket["publication"],"specification":ticket["specification"],
        "side":"buy","instruction":{"order_type":"market","product":"carry","validity":"ioc"},"terms":{"quantity":"5"}}})).await;
    let order = &order["order"];
    let limit = Instant::now() + Duration::from_secs(15);
    loop {
        let orders = pilot
            .exec(&alice, json!({"operation":"orders","order":order}))
            .await;
        if orders[0]["status"] == "filled" {
            break;
        }
        assert!(Instant::now() < limit, "synthetic order did not fill");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        pilot
            .exec(&alice, json!({"operation":"fills","order":order}))
            .await[0]["quantity"],
        "50"
    );
    assert_eq!(
        pilot
            .exec(&bob, json!({"operation":"orders","order":order}))
            .await,
        json!([])
    );
    assert_ne!(
        pilot
            .send(
                "/mobile/v1/execution",
                &bob,
                Some(json!({"operation":"fills","order":order}))
            )
            .await
            .0,
        200
    );
    println!(
        "PASS identity scopes cover the exact fill, holdings, orders, watchlists and analytics"
    );

    let addr = "wss://localhost:8794/gateway/v1";
    let tls = transport::client_tls(std::path::Path::new(&cert)).unwrap();
    let connect = |access: &str| {
        let mut request = addr.into_client_request().unwrap();
        request
            .headers_mut()
            .insert("Authorization", format!("Bearer {access}").parse().unwrap());
        connect_async_tls_with_config(
            request,
            None,
            false,
            Some(Connector::Rustls(Arc::clone(&tls))),
        )
    };
    assert!(connect(fixture).await.is_err());
    assert!(connect(&token(&outsider)).await.is_err());
    let (mut socket, _) = connect(&alice).await.unwrap();
    let id = |value: &Value| {
        bytes::Bytes::copy_from_slice(Uuid::parse_str(value.as_str().unwrap()).unwrap().as_bytes())
    };
    let command = parity_db::gateway::wire::Command {
        version: 1,
        revision: 1,
        selectors: vec![parity_db::gateway::wire::Selector {
            instrument: id(instrument),
            listing: id(listing),
            provider: id(&health["source"]),
            dataset: id(&health["dataset"]),
            stream: 1,
            field: 1,
            timeframe: 0,
        }],
    };
    socket
        .send(Message::Binary(command.encode_to_vec().into()))
        .await
        .unwrap();
    let mut snapshot = false;
    let end = Instant::now() + Duration::from_secs(5);
    while !snapshot && Instant::now() < end {
        if let Some(Ok(Message::Binary(frame))) =
            tokio::time::timeout(Duration::from_secs(2), socket.next())
                .await
                .unwrap()
        {
            let frame = parity_db::gateway::wire::Envelope::decode(frame).unwrap();
            snapshot = frame.kind == parity_db::gateway::INITIAL;
        }
    }
    assert!(snapshot, "authorized snapshot");
    let epoch = bob_view["epoch"].as_str().unwrap();
    let cursor = bob_view["revision"].as_i64().unwrap();
    let market = bob_view["market"].as_u64().unwrap();
    let query = format!("/mobile/v1/portfolio/stream?epoch={epoch}&after={cursor}&market={market}");
    let stream = |token: &str| {
        pilot
            .http
            .get(format!("https://localhost:8794{query}"))
            .bearer_auth(token)
            .header("X-Request-ID", Uuid::new_v4().to_string())
            .send()
    };
    assert!(!stream(&alice).await.unwrap().status().is_success());
    let mut bob_stream = stream(&bob).await.unwrap();
    assert!(bob_stream.status().is_success());
    let first = bob_stream.chunk().await.unwrap().unwrap();
    assert!(std::str::from_utf8(&first).unwrap().contains("\"data\""));
    pilot.identity("logout", &bob, json!({})).await;
    let terminal = bob_stream.bytes().await.unwrap();
    assert!(
        std::str::from_utf8(&terminal)
            .unwrap()
            .contains("\"status\":401")
    );

    let revoked = Instant::now();
    sqlx::query("UPDATE execution.account_grant SET revoked=true WHERE principal=$1")
        .bind(Uuid::from_u128(31))
        .execute(&pilot.authority)
        .await
        .unwrap();
    let closed = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(message) = socket.next().await {
            if matches!(message, Ok(Message::Close(_)) | Err(_)) {
                return;
            }
        }
    })
    .await;
    assert!(closed.is_ok());
    assert!(connect(&alice).await.is_err());
    assert_eq!(pilot.send(&chart_path, &alice, None).await.0, 403);
    assert_eq!(
        pilot
            .send(
                "/mobile/v1/execution",
                &alice,
                Some(json!({"operation":"orders"}))
            )
            .await
            .0,
        403
    );
    println!(
        "PASS private grant withdrawal in {} ms and portfolio logout",
        revoked.elapsed().as_millis()
    );
    sqlx::query("UPDATE execution.account_grant SET revoked=false WHERE principal=$1")
        .bind(Uuid::from_u128(31))
        .execute(&pilot.authority)
        .await
        .unwrap();
    let refresh = alice_tokens["refresh"].as_str().unwrap();
    let rotated = pilot
        .identity("refresh", "", json!({"challenge":refresh}))
        .await;
    let new_access = token(&rotated);
    let (mut family_stream, _) = connect(&new_access).await.unwrap();
    assert_eq!(
        pilot
            .send(
                "/v1/identity/refresh",
                "",
                Some(json!({"challenge":refresh}))
            )
            .await
            .0,
        401
    );
    assert!(connect(&new_access).await.is_err());
    assert!(
        tokio::time::timeout(Duration::from_secs(3), async {
            while let Some(message) = family_stream.next().await {
                if matches!(message, Ok(Message::Close(_)) | Err(_)) {
                    break;
                }
            }
        })
        .await
        .is_ok()
    );
    println!("PASS refresh reuse revoked an active private connection and its rotated credential");
    let outsider = token(&outsider);
    sqlx::query("UPDATE identity.financial_principal SET user_id=(SELECT user_id FROM identity.email WHERE address='unmapped@example.test') WHERE principal_id=$1")
        .bind(Uuid::from_u128(31)).execute(&pilot.identity).await.unwrap();
    let (mut expired, _) = connect(&outsider).await.unwrap();
    sqlx::query(
        "UPDATE identity.session SET access_expiry=statement_timestamp()-interval '1 second'
        WHERE user_id=(SELECT user_id FROM identity.email WHERE address='unmapped@example.test')",
    )
    .execute(&pilot.identity)
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(3), async {
            while let Some(message) = expired.next().await {
                if matches!(message, Ok(Message::Close(_)) | Err(_)) {
                    break;
                }
            }
        })
        .await
        .is_ok()
    );
    assert_eq!(
        pilot.send("/mobile/v1/health", &outsider, None).await.0,
        403
    );
    println!("PASS access-token expiry closed the private socket");
    if let (Ok(serial), Ok(pin)) = (
        std::env::var("PARITY_SECURITY_EMULATOR"),
        std::env::var("PARITY_SECURITY_EMULATOR_PIN"),
    ) {
        assert!(
            serial.starts_with("emulator-")
                && (6..=12).contains(&pin.len())
                && pin.bytes().all(|c| c.is_ascii_digit())
        );
        let first = pilot.register("android-restore-a@example.test", None).await;
        let second = pilot.register("android-restore-b@example.test", None).await;
        let mut device = Command::new("adb").args(["-s", &serial, "shell", "-T",
            "run-as dev.parity.mobile.identity.debug sh -c 'umask 077; mkdir -p files; cat > files/identity-instrumentation-private.json'"])
            .stdin(Stdio::piped()).stdout(Stdio::null()).spawn().unwrap();
        device
            .stdin
            .take()
            .unwrap()
            .write_all(
                json!({ "first":first, "second":second })
                    .to_string()
                    .as_bytes(),
            )
            .unwrap();
        assert!(device.wait().unwrap().success());
        let test = Command::new("adb").args(["-s", &serial, "shell", "am", "instrument", "-w", "-r",
            "-e", "class", "dev.parity.mobile.IdentityIntegrationTest#encryptedSessionRequiresNativeCredentialAndClearsAcrossAccounts",
            "-e", "nativePin", &pin, "-e", "serverRestore", "true",
            "dev.parity.mobile.identity.debug.test/androidx.test.runner.AndroidJUnitRunner"]).output().unwrap();
        let _ = Command::new("adb").args(["-s", &serial, "shell",
            "run-as dev.parity.mobile.identity.debug rm -f files/identity-instrumentation-private.json"])
            .stdout(Stdio::null()).status();
        let result = String::from_utf8_lossy(&test.stdout);
        println!("{result}");
        assert!(
            test.status.success()
                && result.contains("OK (1 test)")
                && !result.contains("ASSUMPTION_FAILURE")
        );
        println!(
            "PASS actual Android Keystore restore, server rotation, logout and second account"
        );
    }
}
