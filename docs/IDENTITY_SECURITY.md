# Identity, accounts and security

## Continuation checkpoint

Baseline `4c7609c`. Prior work added the isolated schema, versioned identity API, Google verifier, TOTP and recovery, rotating sessions, financial principal adapter, and native account screens. The reviewed assignment is limited to synthetic and loopback verification.

- [x] Recovered the in-progress files and prior compile and test logs.
- [x] Rechecked 64 protected reference hashes and seven benchmark archives. Existing migration and protocol files match the baseline.
- [x] Recovered the initial PostgreSQL release pass and Android debug, release, JVM and lint pass. The initial PostgreSQL pass preceded additional scope and abuse tests.
- [x] Recorded the refreshed identity, catalog, Rust, Android JVM and portfolio evidence.
- [x] Verified both TLS groups over the WebSocket fixture.
- [x] Recorded advisory results and remaining resource and deployment gates.
- [x] Recorded the execution and historical storage regression results.
- [x] Recorded the final Android HTTPS result and prepared the reviewed local checkpoint.

This report records the original isolated pilot. The next review records integrated financial authorization, native session evidence and the database inventory. [Final integration and database audit](SECURITY_DATABASE_AUDIT.md)

Run artifacts and failed attempts are kept in `target/identity-security/`. This file will record the exact results that apply to the reviewed source.

## Implemented boundary

The `identity` schema separates verified email, password credentials, external identities, authenticator enrollment, one-use challenges, recovery codes, device sessions, refresh history, audit events, and financial-principal mappings. The API uses the existing Rust and Tokio gateway executable and a restricted SQLx pool. The loopback listener exposes `POST /v1/identity/{operation}`. Android builds with an identity endpoint get a separate package and encrypted storage. The synthetic trading, market and portfolio fixture continues to use its own endpoints, database roles and session credentials. The Android identity shell has Market, Trade and Portfolio, with account-owned watchlist names under Market.

Email registration proves ownership before reserving the address or accepting a password. Known-address and unknown-address email requests have the same response and a 150 ms minimum response time. Login takes an Argon2id verification path for unknown and known addresses. The configured local common-password corpus is consulted without network calls. The policy permits 15–256 Unicode code points within an additional 1,024-byte request bound. Password changes keep the existing authenticator, increment the credential revision and revoke sessions in one transaction. Password hashes use Argon2id v19 with 64 MiB, three passes, one lane and a random salt. Stored PHC parameters trigger rehash after successful password verification when they differ from policy. Two password workers by default reserve up to 128 MiB of Argon2 working memory. Authenticate and refresh do not hash passwords. [NIST SP 800-63B-4](https://pages.nist.gov/800-63-4/sp800-63b.html) · [OWASP password storage](https://cheatsheetseries.owasp.org/cheatsheets/Password_Storage_Cheat_Sheet.html)

TOTP uses RFC 6238 and accepts at most one step of clock skew either side of the server clock. A user lock fences each accepted timestep and each credential revision. A password or Google proof is restricted to the next required challenge. Recovery requires a valid primary credential and a one-time recovery code before the user can replace their authenticator. Recovery revokes sessions and successful replacement rotates the remaining codes. Loss of all factors has no recovery path in this assignment. A future independently verified identity process would need evidence, limited reviewers, audited action, notifications and a waiting period.

Access and refresh credentials each contain 256 random bits. The database stores operation-specific SHA-256 digests. Defaults are five minutes access lifetime, seven days refresh inactivity, and 30 days absolute lifetime. Refresh rotation invalidates the old access digest. Confirmed reuse revokes the complete family in the same transaction. A lost refresh response has the same semantics as any other reuse. Android serializes refresh, disables transport retry, removes the saved predecessor before dispatch and requires sign-in again if the result is unknown. PostgreSQL is consulted at each protected request. No session cache is configured. The reusable private writer lease rechecks the session and domain scope each second and expires after two seconds if a check stalls or fails. Revoking or rotating the presented session also closes its lease. A host must use the lease before enqueueing or sending private data. Already-sent bytes cannot be recalled.

The financial bridge resolves the permanent, provisioned principal from the bearer and then uses the existing execution and portfolio grants. It exposes typed calls for orders, holdings, transactions, portfolio analytics, scenarios and historical paging in the trusted host. Historical paging delegates scope construction to that host and reuses source and cursor authorization. Watchlist lookup and deletion bind both the owner and target. New accounts have no financial mapping. The loopback identity HTTP listener exposes account management and watchlist names. The existing native synthetic workspaces are separate. Full financial UI and HTTP or WebSocket routing for identity accounts remain to be integrated and verified.

## Runtime configuration

Use a fresh disposable PostgreSQL database whose name begins with `parity_test_` followed by 32 hexadecimal digits. Use the existing isolated `parity_test_admin` bootstrap on IPv4 loopback. Set `PARITY_IDENTITY_MIGRATION_URL` in the migration process environment and run `parity-gateway identity-migrate`. Provision a dedicated login that inherits `parity_identity`. Use a separate login inheriting `parity_identity_delivery` for the delivery worker. Grant the app no execution or portfolio writer privileges. A trusted administrator must provision the financial principal mapping and each domain grant separately.

Load `PARITY_IDENTITY_DATABASE_URL` and `PARITY_IDENTITY_KEYS` from the runtime secret store. The latter contains comma-separated entries in `version:64-hex-digits` form with the active version first. Generate each key independently with an operating-system CSPRNG. Keep the key manifest and its backups separate from the database and TLS material. AES-256-GCM binds record purpose, user or outbox ID, and key version. Rotation adds a new active version and retains old versions for reads. Rewrap remaining records before destroying an old key. A coordinated offline rewrap, key restoration drill and corruption recovery procedure still need operational verification.

Start the pilot with a localhost TLS certificate, its matching private key and a reviewed local password blocklist. The blocklist is UTF-8 with one entry per line and should cover frequently used or compromised values. The small fixture corpus verifies the mechanism. The supported export and maintenance of a deployment corpus need owner review. [Have I Been Pwned offline hash downloader](https://github.com/HaveIBeenPwned/PwnedPasswordsDownloader)

```powershell
parity-gateway identity --listen 127.0.0.1:8794 --cert localhost.crt --key localhost.key --password-blocklist common-passwords.txt
./scripts/test-db.ps1 -Identity -IdentityRelease -Offline -PgBin target/phase-3r/pg187-lab/pgsql/bin
```

The transactional outbox encrypts pending code-bearing messages, supports a separate delivery role, and erases the ciphertext after successful delivery. The worker accepts a delivery implementation with a stable message ID and a five-second deadline. It is at-least-once across an interrupted acknowledgement. Retain expired/revoked family history through the maximum active family lifetime. Establish bounded retention for expired challenges, ended families, audit and outbox records before deployment. The current in-memory recipient verifies local delivery. The mail provider, sender domain verification, bounce handling, proposed notification templates, delivery retry schedule and privacy retention policy remain external gates.

### Google

Create one Google Cloud Web OAuth client and Android clients for each actual package/signing certificate combination in the same project. Configure the consent screen and its test users. The pilot has package `dev.parity.mobile.identity` with a `.debug` suffix for debug. Use the appropriate signing certificate SHA-1 from Gradle `signingReport` to configure each Android client. Supply the Web ID as `PARITY_GOOGLE_WEB_CLIENT_ID` and `-PparityGoogleAudience`, and any expected Android authorized-party client IDs as a comma-separated `PARITY_GOOGLE_ANDROID_CLIENT_IDS`. The client IDs are public configuration. The selected ID-token flow needs no mobile OAuth secret.

The server accepts RS256 with Google's JWKS, canonicalizes Google's two supported issuer spellings, validates the signed audience and any present authorized-party claim, and burns a server nonce at successful use. Cached keys follow bounded Google cache lifetimes and stop being trusted after expiry. Unrecognized signing keys trigger a bounded refresh. Google authority for initial verified email is limited to Gmail and Workspace. Linked users keep their permanent Parity identity when Google sends a different email. Email collisions do not link accounts. Linking requires the active session, a current unused TOTP code and a distinct, newly issued Google proof. The user can unlink only while a password method remains. Live Google login and current production consent configuration remain unverified. [Google ID-token validation](https://developers.google.com/identity/sign-in/android/backend-auth) · [Credential Manager integration](https://developer.android.com/identity/sign-in/credential-manager-siwg-implementation)

### Android

Build with `-PparityIdentityEndpoint=https://localhost:8794`, the fixture CA property pointing to the actual loopback certificate, and the existing protoc property. This selects the separate identity pilot APK. With ADB reverse for port 8794, use the same endpoint from the emulator. Android 11 and later use the native strong-biometric or device-credential prompt. Android 10 uses the OS device-credential screen. A configured screen lock is required. Keystore uses the platform-backed AES key with a five-minute user-authentication window. If the authentication window closes during refresh, a token can remain in memory only and requires full sign-in after in-process credentials are cleared. Sensitive screens use secure window flags. Background timeout is 30 seconds and foreground inactivity timeout is three minutes. Screen prompts and key hardware capabilities require qualification on physical Android hardware. [Android biometric authentication](https://developer.android.com/identity/sign-in/biometric-auth)

## Threat model and release gates

| Boundary | Control | Evidence or outstanding work |
| --- | --- | --- |
| Email ownership and authentication | Generic responses, local blocklist, bounded hashing, addresses reserved only after verification | Synthetic accounts and isolated outbox. Statistical timing analysis and real mail needed. |
| Credential theft and replay | Short-lived bearer, TOTP step fence, credential revision, transactional rotation, family revocation and native keystore | Lost response and concurrent refresh tests. Phishing resistance, rooted/compromised device recovery and external review remain open. |
| Abuse across processes | Bounded per-process aggregate, network and operation budgets, plus a durable per-user MFA budget | Single-host pilot only. Multiple replicas need coordinated throttling or a trusted admission layer. Loopback peer comes from the socket. Forwarded headers have no authority. |
| Resource isolation | Verified session maps to a separate principal. Domain and source grants still govern the request. | Synthetic cross-account negative tests. Private financial route wiring and long-running stream revocation qualification remain open. |
| Service credentials and storage | Distinct database roles, bound SQL values, audit insert-only for runtime, versioned encrypted records | Restore and rotate keys in a representative deployment. Protect process environment and database logs. Audit access, delivery retention and leak detection still need operating controls. |
| Host or provider failure | Bounded connections, no stale authorization cache, fail-closed expired JWKS and bounded private lease | Linux mixed-load, provider failure drills, off-host recovery, and independent security assessment remain release gates. |

Keep the current Rust/PostgreSQL implementation for this scope. A managed identity provider can transfer password/MFA operations and federation maintenance, but requires a documented service cost, external account and recovery data ownership. A self-hosted identity server brings a broader credential feature set, separate software lifecycle and a migration/integration boundary. Both choices would still need Parity's own financial authorization. Revisit if the team cannot meet key, recovery, abuse and independent-review obligations, or if passkeys and additional providers justify a mature platform integration.

## Dependency review

The new runtime packages are Argon2 0.6.0, TOTP-RS 6.0.0, jsonwebtoken 12.0.0 and reqwest 0.13.5. They use MIT or Apache-2.0 licensing. The gateway reuses ring 0.17, rustls 0.23 and the compatible zeroize and subtle libraries. The optional hybrid build uses rustls's AWS-LC provider. Android uses Credential Manager 1.6.0, Play Services Auth integration and Google ID 1.1.1. Alternatives evaluated here share the requirement for a maintained, replaceable token and credential verification boundary. [RustCrypto Argon2](https://crates.io/crates/argon2/0.6.0) · [Credential Manager release notes](https://developer.android.com/jetpack/androidx/releases/credentials) · [rustls AWS-LC groups](https://docs.rs/rustls/latest/rustls/crypto/aws_lc_rs/static.DEFAULT_KX_GROUPS.html)

- Cargo Audit 0.23.0 reported two vulnerabilities in the lockfile. The PostgreSQL Windows runtime graph has neither the dormant SQLite package nor RSA 0.9.10. It uses RSA 0.10.0 for JWT verification. The existing chrono 0.4.45 maintenance advisory is open. Keep the dormant SQLx features disabled and review the advisories before changing feature sets. [Raw audit](../target/identity-security/rust-audit.json) · [SQLite advisory](https://rustsec.org/advisories/RUSTSEC-2026-0459.html) · [RSA advisory](https://rustsec.org/advisories/RUSTSEC-2023-0071.html)
- The OSV Maven batch query examined 226 locked Android coordinates. Five flagged coordinates were scoped to `androidLintTool` in the lockfile. These findings apply to the build tool environment and need planned remediation. No reported matches appeared on the locked APK runtime configurations in that query. The query does not cover proprietary on-device components or the operating system. [Raw OSV result](../target/identity-security/android-osv.json)

## Evidence recorded during continuation

The initial isolated release run passed before the expanded Google and watchlist checks. An expanded run caught a PKCS#8/PKCS#1 encoding mismatch in the synthetic signer. The corrected release run passed registration, TOTP, reset, recovery, concurrent refresh and session revocation, Google registration and return, concurrent linking, principal isolation, and watchlist scoping. [Initial pass](../target/identity-security/identity-release-02.log) · [Failed signing fixture](../target/identity-security/identity-release-03.log) · [Earlier release sample](../target/identity-security/identity-release-final.log) · [Reviewed release sample](../target/identity-security/identity-release-reviewed.log)

| Operation | Samples | P50 | P95 | P99 |
| --- | ---: | ---: | ---: | ---: |
| Authoritative session lookup | 1,000 | 0.233 ms | 0.334 ms | 0.485 ms |
| Primary login | 40 | 182.477 ms | 201.256 ms | 286.229 ms |
| Argon2id hash | 40 | 177.283 ms | 201.032 ms | 209.632 ms |
| Transactional refresh | 100 | 4.685 ms | 8.282 ms | 8.515 ms |

These are after-dispatch sequential Windows loopback timings on a Ryzen 7 8845HS, collected with other verification work active. Mean latency implies roughly 4,170 session lookups/s, 5.3 primary logins/s and 195 refreshes/s at concurrency one. Concurrent capacity, CPU, allocation and memory profiles remain open. One revoked private lease closed after 1,010.321 ms. No market tick performs session validation and the pilot has no session cache.

The portfolio release oracle verified exactly five units, one scoped transaction, denial of the other book and cross-account consolidation, and denial of guessed order identifiers when the actor had only portfolio rights. The existing independent accounting, source revocation and PostgreSQL restart oracles passed in the same run. Its initial launcher retained a restarted PostgreSQL stdout handle on Windows. The owned cluster was stopped after the test result and the restart fixture now writes diagnostic logs to a separate file. [Portfolio regression](../target/identity-security/portfolio-regression.log)

The first Rust WebSocket test offered the provider's default ordering and negotiated X25519, failing the hybrid assertion. With explicit client preference, both ends verified `X25519MLKEM768`; a ring client on the same server verified `X25519`. Both completed the WebSocket payload exchange. Single debug samples measured 50.733 ms hybrid and 3.942 ms classical including loopback connection and cold provider startup. These samples establish compatibility only. [Initial result](../target/identity-security/tls-websocket-02.log) · [Verified groups](../target/identity-security/tls-websocket-03.log)

For a reproducible localhost check, issue a localhost server leaf from a disposable CA. Build and install the pilot APK and test APK with the CA certificate as `parityFixtureCa`. Use an emulator serial and pair port 8794 through ADB reverse. On Windows the selected AWS-LC build supports the prebuilt NASM option. The smoke test launches the binary and its own mail fixture under a fresh database, and tears down the child server.

```powershell
$pg = 'target/phase-3r/pg187-lab/pgsql/bin'
$env:AWS_LC_SYS_PREBUILT_NASM = '1'
cargo test --locked --bin parity-gateway --features identity-hybrid-tls negotiated_hybrid_and_classical_websocket -- --nocapture
cargo build --locked --release --bin parity-gateway --features identity-hybrid-tls
$env:PARITY_IDENTITY_PILOT_BIN = (Resolve-Path target/release/parity-gateway.exe).Path
$env:PARITY_IDENTITY_PILOT_CERT = (Resolve-Path target/identity-security/tls/server.crt).Path
$env:PARITY_IDENTITY_PILOT_KEY = (Resolve-Path target/identity-security/tls/server.key).Path
$env:PARITY_IDENTITY_PILOT_CA = (Resolve-Path target/identity-security/tls/ca.crt).Path
$env:PARITY_IDENTITY_PILOT_HYBRID = '1'
$env:PARITY_IDENTITY_PILOT_EMULATOR = 'emulator-5554'
adb -s emulator-5554 reverse tcp:8794 tcp:8794
./scripts/test-db.ps1 -Identity -IdentityPilot -IdentityRelease -PgBin $pg
```

Set `PARITY_IDENTITY_PILOT_OPENSSL` to execute the additional peer-side negotiation assertions using OpenSSL 3.5 or later. The probe validates the localhost certificate and independently selects each group. Keep TLS diagnostics out of ordinary server operation unless needed for a controlled verification.

Earlier HTTPS runs found a missing crypto-provider initialization in the client harness, a missing database CONNECT grant after bootstrap, and a CA certificate passed as the server leaf. A later run verified both groups and completed 40 authenticated requests before hitting the 30-second connection lifetime during a login. The listener now drains active requests before closing. The debug Argon2 workload still exceeded the five-second test-client budget under concurrent compilation. Use a release server for the full credential workload. [Handshake and lifecycle failure](../target/identity-security/pilot-https-android-final.log) · [Debug password timeout](../target/identity-security/pilot-https-android-final-02.log)

The release server accepted HTTPS with `X25519MLKEM768` and `X25519` in OpenSSL peer probes. The API 37 x86-64 emulator negotiated `X25519` with the hybrid-enabled server through the existing Android TLS stack. Both emulator tests passed in that run. They covered the cold-launch device-credential requirement, HTTPS registration admission and rejection of an unauthenticated security request. A subsequent host request used a connection idle beyond the listener's header deadline and failed. The pilot clients now discard idle connections after three seconds, before the five-second listener deadline. [Groups, emulator and idle failure](../target/identity-security/pilot-https-android-release.log)

The independent release HTTPS suite passed registration, generic registration/reset and login responses, enrollment, MFA, access to security settings and watchlist creation, refusal of the fixture-session header and client-supplied user IDs, throttling, logout, and revoked bearer refusal. Forty sequential authorized status requests had P50 0.444 ms, P95 0.972 ms and P99 1.736 ms. This is measured client dispatch to decoded response on loopback with a warm TLS session. The same run logged single server-side TLS accept samples of 4.228 ms for the offered hybrid group and 3.000 ms for the offered classical group after the initial cold probe. There is no sustained distribution or Android handshake timing claim from these samples. [Release HTTPS evidence](../target/identity-security/pilot-https-release.log)

The final combined run passed the two emulator tests and the release HTTPS suite in the same session. OpenSSL negotiated both groups with certificate verification. Android used `X25519` through its existing TLS stack. Forty authorized requests in that run had P50 0.672 ms, P95 0.985 ms and P99 1.031 ms. The run used the app's actual HTTP-client configuration and established a fresh host connection after the emulator checks. Earlier runs retained a failing accessibility text lookup and an Android connectivity failure. The corrected test traverses the visible Compose nodes and reports the actual network exception if it fails. [Final combined run](../target/identity-security/pilot-https-android-reviewed-02.log) · [Early Android attempt](../target/identity-security/pilot-https-android-classical.log) · [Intermittent Android failure](../target/identity-security/pilot-https-android-reviewed.log)

## Regression evidence

- Rust formatting, 90 default tests, debug and release builds, and all-feature all-target Clippy with warnings denied passed. Isolated database and TLS cases are reported separately. [Rust tests](../target/identity-security/rust-all.log) · [Debug build](../target/identity-security/debug-build.log) · [Release build](../target/identity-security/release-build.log) · [Final gateway build](../target/identity-security/gateway-release-final.log) · [Clippy](../target/identity-security/clippy-reviewed.log)
- All 167 labeled PostgreSQL catalog checks passed. The catalog harness timed out waiting 20 seconds for shutdown during a 35-second checkpoint. PostgreSQL completed that checkpoint and shut down. No catalog-case failure was recorded. [Catalog checks](../target/identity-security/catalog-regression.log) · [Shutdown evidence](../target/identity-security/catalog-db-shutdown.log)
- Android assembled debug, release and instrumentation APKs, ran 12 JVM tests, and passed lint. A preliminary lint check rejected the ActivityResult/Fragment combination. The Android 10 branch uses the OS credential intent through the supported framework callback. [Android build](../target/identity-security/android-reviewed-02.log) · [Earlier lint result](../target/identity-security/android-identity-build.log)
- The isolated execution regression verified 33 orders, zero duplicate external mutations, and restoration of 18 tables. The TimescaleDB core historical regression passed in its own cluster. [Execution](../target/identity-security/execution-regression.log) · [History](../target/identity-security/history-regression.log)
- All 64 reference hashes and the seven saved archive digests matched. The 14 original migrations and later historical, execution and portfolio migrations match `4c7609c`. [Integrity](../target/identity-security/integrity.json)
