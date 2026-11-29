#[path = "asset_image.rs"]
mod artwork;
#[path = "asset_download.rs"]
mod download;

use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read, Write},
    path::{Component, Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Utc};
use clap::{Parser, Subcommand};
use futures_util::{StreamExt, stream};
use parity_db::assets::{
    Logos, MANIFEST, MAX_INPUT, MAX_MANIFEST, MAX_RENDITION, Manifest, SIZES, bundle, digest_shape,
};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, PgConnection, PgPool, postgres::PgPoolOptions};
use tokio::process::Command;
use uuid::Uuid;

const PIPELINE: i32 = 1;
const MAX_RECORDS: usize = 25_000;

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    action: Action,
}

#[derive(Subcommand)]
enum Action {
    Migrate,
    Import {
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        files: Option<PathBuf>,
        #[arg(long = "allow-origin")]
        origins: Vec<String>,
        #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u32).range(1..=12))]
        jobs: u32,
        #[arg(long)]
        refresh: bool,
    },
    Publish {
        #[arg(long)]
        root: PathBuf,
    },
    Withdraw {
        #[arg(long)]
        root: PathBuf,
        request: String,
    },
    Reclaim {
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        apply: bool,
    },
    Verify {
        #[arg(long)]
        root: PathBuf,
    },
    Rebuild {
        #[arg(long)]
        root: PathBuf,
    },
    #[command(hide = true)]
    Render {
        input: PathBuf,
        output: PathBuf,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Review {
    provider: String,
    source_url: String,
    file: Option<PathBuf>,
    variant: String,
    target: Uuid,
    proof: Proof,
    reviewer: String,
    rights: String,
    rights_reference: String,
    identity_reference: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case", tag = "kind", deny_unknown_fields)]
enum Proof {
    IssuerRegistry {
        registry: Uuid,
        value: String,
    },
    Isin {
        value: String,
    },
    ExchangeId {
        namespace: Uuid,
        listing: Uuid,
        value: String,
        effective: DateTime<Utc>,
    },
    CatalogEvidence {
        evidence: Uuid,
    },
}

impl Review {
    fn validate(&self) -> Result<()> {
        ensure!(
            !self.target.is_nil() && matches!(self.variant.as_str(), "default" | "light" | "dark"),
            "invalid reviewed target or variant"
        );
        ensure!(
            [&self.provider, &self.reviewer, &self.rights]
                .into_iter()
                .all(|s| !s.trim().is_empty() && s.len() <= 80),
            "invalid provider, reviewer or rights code"
        );
        ensure!(
            [&self.rights_reference, &self.identity_reference]
                .into_iter()
                .all(|s| !s.trim().is_empty() && s.len() <= 1024),
            "missing or oversized provenance"
        );
        let url = reqwest::Url::parse(&self.source_url)?;
        ensure!(
            self.source_url.len() <= 1024
                && url.scheme() == "https"
                && url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none(),
            "expected provenance HTTPS URL without credentials or query"
        );
        let value = match &self.proof {
            Proof::IssuerRegistry { value, .. }
            | Proof::Isin { value }
            | Proof::ExchangeId { value, .. } => value.as_str(),
            _ => "-",
        };
        ensure!(
            !value.is_empty() && value.len() <= 255,
            "invalid identity evidence value"
        );
        Ok(())
    }

    async fn resolved(&self, db: &PgPool) -> Result<Option<(Option<Uuid>, Option<Uuid>)>> {
        let (verified, issuer) = match &self.proof {
            Proof::IssuerRegistry { registry, value } => (sqlx::query_scalar::<_,Uuid>("SELECT issuer_id FROM instrument.issuer_identity WHERE registry_id=$1 AND value=$2").bind(registry).bind(value).fetch_optional(db).await?, true),
            Proof::Isin { value } => (sqlx::query_scalar("SELECT instrument_id FROM instrument.isin_identity WHERE isin=$1").bind(value).fetch_optional(db).await?, false),
            Proof::ExchangeId { namespace, listing, value, effective } => (sqlx::query_scalar("SELECT instrument_id FROM instrument.identifier_assignment WHERE namespace_id=$1 AND listing_id=$2 AND value=$3 AND effective_during @> $4::timestamptz AND upper_inf(recorded_during) AND standard NOT IN ('symbol','symbol_series','isin')").bind(namespace).bind(listing).bind(value).bind(effective).fetch_optional(db).await?, false),
            Proof::CatalogEvidence { evidence } => (sqlx::query_scalar("SELECT id FROM instrument.instrument WHERE id=$1 AND evidence_id=$2 AND kind IN ('benchmark','currency_pair','commodity')").bind(self.target).bind(evidence).fetch_optional(db).await?, false),
        };
        Ok((verified == Some(self.target)).then_some(if issuer {
            (None, verified)
        } else {
            (verified, None)
        }))
    }
}

async fn migrate() -> Result<()> {
    let mut conn = PgConnection::connect(&std::env::var("PARITY_ASSET_MIGRATION_URL")?).await?;
    // The software operator explicitly supplies the installation target. The repo's verification launcher only supplies isolated targets.
    sqlx::raw_sql("CREATE SCHEMA IF NOT EXISTS asset_migrations; REVOKE ALL ON SCHEMA asset_migrations FROM PUBLIC;
        DO $$ BEGIN IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname='parity_asset_writer') THEN CREATE ROLE parity_asset_writer NOLOGIN; END IF; END $$;
        SET search_path TO asset_migrations,pg_catalog;").execute(&mut conn).await?;
    sqlx::migrate!("./asset-migrations")
        .run_direct(&mut conn)
        .await?;
    Ok(())
}

async fn database() -> Result<PgPool> {
    PgPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&std::env::var("PARITY_ASSET_DATABASE_URL")?)
        .await
        .context("open artwork metadata database")
}

fn open_root(root: &Path) -> Result<(PathBuf, File)> {
    fs::create_dir_all(root)?;
    let root = root.canonicalize()?;
    let lock = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join("writer.lock"))?;
    lock.try_lock()
        .context("another process owns this logo store")?;
    fs::create_dir_all(root.join("original"))?;
    fs::create_dir_all(root.join("webp"))?;
    Ok((root, lock))
}

fn sync_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut tmp = tempfile::NamedTempFile::new_in(path.parent().unwrap())?;
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path)?;
    sync_directory(path.parent().unwrap())
}

#[cfg(unix)]
fn sync_directory(directory: &Path) -> Result<()> {
    File::open(directory)?.sync_all()?;
    Ok(())
}
#[cfg(not(unix))]
fn sync_directory(_: &Path) -> Result<()> {
    Ok(())
}

fn file_bytes(path: &Path, max: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let file = File::open(path)?;
    ensure!(file.metadata()?.is_file(), "expected ordinary artwork file");
    file.take(max as u64 + 1).read_to_end(&mut bytes)?;
    ensure!(
        !bytes.is_empty() && bytes.len() <= max,
        "artwork byte bound"
    );
    Ok(bytes)
}

fn valid_bundle(root: &Path, hash: &str) -> bool {
    digest_shape(hash)
        && SIZES.into_iter().all(|size| {
            fs::symlink_metadata(bundle(root, hash).join(format!("{size}.webp")))
                .is_ok_and(|meta| meta.is_file() && (12..=MAX_RENDITION).contains(&meta.len()))
        })
}

fn bundle_hash(path: &Path) -> Result<String> {
    let mut hash = blake3::Hasher::new();
    hash.update(b"parity webp bundle v1\0");
    for size in SIZES {
        let pixels = file_bytes(&path.join(format!("{size}.webp")), MAX_RENDITION as usize)?;
        hash.update(&size.to_le_bytes());
        hash.update(&(pixels.len() as u64).to_le_bytes());
        hash.update(&pixels);
    }
    Ok(hash.finalize().to_hex().to_string())
}

async fn render(root: &Path, input: &[u8], original: &str) -> Result<(String, String, i32, i32)> {
    let work = tempfile::tempdir_in(root)?;
    let source = work.path().join("input");
    fs::write(&source, input)?;
    let output = work.path().join("output");
    fs::create_dir(&output)?;
    let result = tokio::time::timeout(
        Duration::from_secs(8),
        Command::new(std::env::current_exe()?)
            .arg("render")
            .arg(&source)
            .arg(&output)
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await??;
    ensure!(
        result.status.success(),
        "artwork validation or transformation failed"
    );
    let (format, w, h): (String, i32, i32) = serde_json::from_slice(&result.stdout)?;
    let hash = bundle_hash(&output)?;
    let destination = bundle(root, &hash);
    if !destination.exists() {
        for size in SIZES {
            File::options()
                .write(true)
                .open(output.join(format!("{size}.webp")))?
                .sync_all()?;
        }
        sync_directory(&output)?;
        // Other workers may have committed the same bundle while we rendered it.
        if let Err(error) = fs::rename(&output, &destination)
            && !valid_bundle(root, &hash)
        {
            return Err(error.into());
        }
        sync_directory(&root.join("webp"))?;
    } else if !bundle_hash(&destination).is_ok_and(|current| current == hash) {
        for size in SIZES {
            let name = format!("{size}.webp");
            sync_write(
                &destination.join(&name),
                &file_bytes(&output.join(name), MAX_RENDITION as usize)?,
            )?;
        }
    }
    let source_path = root.join("original").join(original);
    if !file_bytes(&source_path, MAX_INPUT)
        .is_ok_and(|stored| blake3::hash(&stored).to_hex().as_str() == original)
    {
        sync_write(&source_path, input)?;
    }
    Ok((hash, format, w, h))
}

type Receipt = (
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);
struct Importer<'a> {
    db: &'a PgPool,
    root: &'a Path,
    files: Option<&'a Path>,
    download: &'a download::Download,
    refresh: bool,
}

impl Importer<'_> {
    async fn review(&self, row: Review) -> Result<&'static str> {
        row.validate()?;
        let evidence = serde_json::to_value(&row)?;
        let id = blake3::hash(&serde_json::to_vec(&row)?)
            .to_hex()
            .to_string();
        let previous: Option<Receipt> = sqlx::query_as("SELECT decision,original_hash,rendition_hash,etag,modified FROM artwork.review WHERE request=$1").bind(&id).fetch_optional(self.db).await?;
        if previous.as_ref().is_some_and(|p| p.0 == "withdrawn") {
            return Ok("withdrawn");
        }
        let association = row.resolved(self.db).await?;
        if row.rights != "public_immutable" || association.is_none() {
            let reason = if row.rights == "public_immutable" {
                "identity unverified or conflicting"
            } else {
                "no reviewed perpetual public-delivery rights"
            };
            self.quarantine(&id, &row, &evidence, reason).await?;
            return Ok("quarantined");
        }
        let current = previous.as_ref().filter(|p| {
            p.0 == "approved"
                && p.1
                    .as_ref()
                    .is_some_and(|hash| self.root.join("original").join(hash).is_file())
                && p.2
                    .as_ref()
                    .is_some_and(|hash| valid_bundle(self.root, hash))
        });
        if current.is_some() && !self.refresh {
            return Ok("unchanged");
        }
        let acquired = if let Some(path) = &row.file {
            ensure!(
                path.components()
                    .all(|part| matches!(part, Component::Normal(_))),
                "unsafe source file path"
            );
            let root = self.files.context("local review requires --files")?;
            let file = root.join(path).canonicalize()?;
            ensure!(file.starts_with(root), "source file escapes sandbox");
            download::Bytes {
                body: file_bytes(&file, MAX_INPUT)?,
                etag: None,
                modified: None,
            }
        } else {
            let Some(response) = self
                .download
                .get(
                    &row.provider,
                    &row.source_url,
                    current.and_then(|p| p.3.as_deref()),
                    current.and_then(|p| p.4.as_deref()),
                )
                .await?
            else {
                return Ok("unchanged");
            };
            response
        };
        let original = blake3::hash(&acquired.body).to_hex().to_string();
        let cached: Option<(String, String, i32, i32)> = sqlx::query_as("SELECT r.rendition_hash,o.format,o.width,o.height FROM artwork.review r JOIN artwork.original o ON o.hash=r.original_hash JOIN artwork.rendition v ON v.hash=r.rendition_hash WHERE o.hash=$1 AND v.version=$2 ORDER BY r.request LIMIT 1").bind(&original).bind(PIPELINE).fetch_optional(self.db).await?;
        let (digest, format, width, height) = if let Some(ready) = cached.filter(|v| {
            valid_bundle(self.root, &v.0)
                && bundle_hash(&bundle(self.root, &v.0)).is_ok_and(|value| value == v.0)
                && file_bytes(&self.root.join("original").join(&original), MAX_INPUT)
                    .is_ok_and(|stored| blake3::hash(&stored).to_hex().as_str() == original)
        }) {
            ready
        } else {
            match render(self.root, &acquired.body, &original).await {
                Ok(receipt) => receipt,
                Err(error) => {
                    self.quarantine(&id, &row, &evidence, &format!("{error:#}"))
                        .await?;
                    return Ok("quarantined");
                }
            }
        };
        let (instrument, issuer) = association.unwrap();
        let mut tx = self.db.begin().await?;
        sqlx::query("INSERT INTO artwork.original VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING")
            .bind(&original)
            .bind(format)
            .bind(width)
            .bind(height)
            .bind(acquired.body.len() as i32)
            .execute(&mut *tx)
            .await?;
        sqlx::query("INSERT INTO artwork.rendition VALUES($1,$2) ON CONFLICT DO NOTHING")
            .bind(&digest)
            .bind(PIPELINE)
            .execute(&mut *tx)
            .await?;
        sqlx::query("INSERT INTO artwork.review(request,provider,source_url,evidence,instrument_id,issuer_id,variant,original_hash,rendition_hash,decision,reason,etag,modified)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,'approved','reviewed identity and public rights',$10,$11)
            ON CONFLICT(request) DO UPDATE SET instrument_id=excluded.instrument_id, issuer_id=excluded.issuer_id, original_hash=excluded.original_hash, rendition_hash=excluded.rendition_hash, decision=excluded.decision, reason=excluded.reason, etag=excluded.etag, modified=excluded.modified, retrieved_at=statement_timestamp() WHERE artwork.review.decision<>'withdrawn'")
            .bind(&id).bind(row.provider).bind(row.source_url).bind(evidence).bind(instrument).bind(issuer).bind(row.variant).bind(original).bind(digest).bind(acquired.etag).bind(acquired.modified).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok("approved")
    }

    async fn quarantine(
        &self,
        id: &str,
        row: &Review,
        evidence: &serde_json::Value,
        reason: &str,
    ) -> Result<()> {
        sqlx::query("INSERT INTO artwork.review(request,provider,source_url,evidence,variant,decision,reason)
            VALUES($1,$2,$3,$4,$5,'quarantined',$6) ON CONFLICT(request) DO UPDATE SET decision='quarantined',reason=excluded.reason WHERE artwork.review.decision<>'withdrawn'")
            .bind(id).bind(&row.provider).bind(&row.source_url).bind(evidence).bind(&row.variant).bind(reason.chars().take(256).collect::<String>()).execute(self.db).await?;
        Ok(())
    }
}

async fn publish(root: &Path, db: &PgPool) -> Result<()> {
    let rows: Vec<(Uuid, String, i64, String)> =
        sqlx::query_as(include_str!("asset_projection.sql"))
            .fetch_all(db)
            .await?;
    ensure!(
        rows.len() <= 250_000,
        "logo projection exceeds bounded publication"
    );
    let mut instruments: HashMap<_, Logos> = HashMap::new();
    let mut validated = std::collections::HashSet::new();
    let mut ambiguous = 0;
    for (id, variant, count, digest) in rows {
        if count != 1 {
            ambiguous += 1;
            continue;
        }
        if validated.insert(digest.clone()) {
            ensure!(
                valid_bundle(root, &digest) && bundle_hash(&bundle(root, &digest))? == digest,
                "missing or damaged asset bundle"
            );
        }
        let logos = instruments.entry(id).or_default();
        match variant.as_str() {
            "default" => logos.default = Some(digest),
            "light" => logos.light = Some(digest),
            "dark" => logos.dark = Some(digest),
            _ => bail!("unknown logo variant"),
        }
    }
    let generation = Uuid::new_v4();
    let manifest = Manifest {
        version: 1,
        generation,
        instruments,
    };
    let bytes = serde_json::to_vec(&manifest)?;
    ensure!(
        bytes.len() as u64 <= MAX_MANIFEST,
        "logo catalogue exceeds bounded manifest"
    );
    sync_write(&root.join(MANIFEST), &bytes)?;
    println!(
        "generation={generation} instruments={} unique_bundles={} ambiguous_variants={ambiguous}",
        manifest.instruments.len(),
        validated.len()
    );
    Ok(())
}

fn read_reviews(path: &Path) -> Result<Vec<Review>> {
    let mut source = BufReader::new(File::open(path)?);
    let mut records = Vec::new();
    let mut line = Vec::new();
    loop {
        line.clear();
        if source.by_ref().take(4097).read_until(b'\n', &mut line)? == 0 {
            break;
        }
        ensure!(
            line.len() <= 4096 && records.len() < MAX_RECORDS,
            "review manifest bound"
        );
        let row: Review = serde_json::from_slice(&line)?;
        row.validate()?;
        records.push(row);
    }
    Ok(records)
}

// Rows in either content table remain retention roots even after withdrawal.
// Only abandoned, never registered writes are reclaimable while a reader may
// still hold a previously published manifest.
async fn reclaim(root: &Path, db: &PgPool, apply: bool) -> Result<()> {
    let queries = [
        ("original", "SELECT hash FROM artwork.original"),
        ("webp", "SELECT hash FROM artwork.rendition"),
    ];
    let manifest = root.join(MANIFEST);
    let published: std::collections::HashSet<String> = if manifest.exists() {
        let manifest: Manifest =
            serde_json::from_slice(&file_bytes(&manifest, MAX_MANIFEST as usize)?)?;
        manifest
            .instruments
            .values()
            .flat_map(Logos::hashes)
            .map(str::to_owned)
            .collect()
    } else {
        Default::default()
    };
    let mut count = 0;
    for (directory, query) in queries {
        let kept: std::collections::HashSet<_> = sqlx::query_scalar::<_, String>(query)
            .fetch_all(db)
            .await?
            .into_iter()
            .collect();
        for entry in fs::read_dir(root.join(directory))? {
            let entry = entry?;
            let hash = entry.file_name();
            let Some(hash) = hash.to_str() else {
                continue;
            };
            if !digest_shape(hash)
                || kept.contains(hash)
                || (directory == "webp" && published.contains(hash))
            {
                continue;
            }
            let kind = entry.file_type()?;
            if directory == "original" && kind.is_file() {
                if apply {
                    fs::remove_file(entry.path())?;
                }
                count += 1;
            } else if directory == "webp" && kind.is_dir() {
                let directory = entry.path();
                let contents = fs::read_dir(&directory)?.collect::<std::io::Result<Vec<_>>>()?;
                if contents.iter().all(|file| {
                    file.file_type().is_ok_and(|t| t.is_file())
                        && matches!(
                            file.file_name().to_str(),
                            Some("64.webp" | "128.webp" | "256.webp")
                        )
                }) {
                    if apply {
                        for file in contents {
                            fs::remove_file(file.path())?;
                        }
                        fs::remove_dir(directory)?;
                    }
                    count += 1;
                }
            }
        }
    }
    println!("orphan_objects={count} applied={apply}");
    Ok(())
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    match Cli::parse().action {
        Action::Migrate => migrate().await,
        Action::Render { input, output } => {
            let metrics = artwork::render(&file_bytes(&input, MAX_INPUT)?, &output)?;
            println!("{}", serde_json::to_string(&metrics)?);
            Ok(())
        }
        Action::Import {
            root,
            input,
            files,
            origins,
            jobs,
            refresh,
        } => {
            let (root, _lock) = open_root(&root)?;
            let db = database().await?;
            let records = read_reviews(&input)?;
            let files = files.map(fs::canonicalize).transpose()?;
            let download = download::Download::new(&origins)?;
            let importer = Importer {
                db: &db,
                root: &root,
                files: files.as_deref(),
                download: &download,
                refresh,
            };
            let mut counts = std::collections::BTreeMap::new();
            let mut jobs = stream::iter(records.into_iter().enumerate().map(|(index, row)| {
                let importer = &importer;
                async move { (index + 1, importer.review(row).await) }
            }))
            .buffer_unordered(jobs as usize);
            while let Some((line, result)) = jobs.next().await {
                let status = result.unwrap_or_else(|error| {
                    eprintln!("review line {line}: {error:#}");
                    "failed"
                });
                *counts.entry(status).or_insert(0) += 1;
            }
            println!("{}", serde_json::to_string(&counts)?);
            ensure!(
                !counts.contains_key("failed"),
                "transient or I/O failures remain; retry the same manifest"
            );
            Ok(())
        }
        Action::Publish { root } => {
            let (root, _lock) = open_root(&root)?;
            publish(&root, &database().await?).await
        }
        Action::Withdraw { root, request } => {
            let (_root, _lock) = open_root(&root)?;
            ensure!(digest_shape(&request), "invalid review request digest");
            let result = sqlx::query("UPDATE artwork.review SET decision='withdrawn',reason='operator withdrawal' WHERE request=$1").bind(request).execute(&database().await?).await?;
            ensure!(result.rows_affected() == 1, "unknown artwork review");
            Ok(())
        }
        Action::Reclaim { root, apply } => {
            let (root, _lock) = open_root(&root)?;
            reclaim(&root, &database().await?, apply).await
        }
        Action::Verify { root } => {
            let manifest: Manifest =
                serde_json::from_slice(&file_bytes(&root.join(MANIFEST), MAX_MANIFEST as usize)?)?;
            let hashes: std::collections::HashSet<_> = manifest
                .instruments
                .values()
                .flat_map(Logos::hashes)
                .collect();
            for hash in &hashes {
                ensure!(
                    digest_shape(hash) && bundle_hash(&bundle(&root, hash))? == **hash,
                    "bundle integrity failure"
                );
            }
            println!("verified {} published assets", hashes.len());
            Ok(())
        }
        Action::Rebuild { root } => {
            let (root, _lock) = open_root(&root)?;
            let db = database().await?;
            let active: Vec<(String,String)> = sqlx::query_as("SELECT DISTINCT r.original_hash,r.rendition_hash FROM artwork.review r
                JOIN artwork.rendition v ON v.hash=r.rendition_hash WHERE r.decision='approved' AND v.version=$1")
                .bind(PIPELINE).fetch_all(&db).await?;
            let mut repaired = 0;
            for (original, published) in active {
                if bundle_hash(&bundle(&root, &published)).is_ok_and(|hash| hash == published) {
                    continue;
                }
                let input = file_bytes(&root.join("original").join(&original), MAX_INPUT)?;
                ensure!(
                    blake3::hash(&input).to_hex().as_str() == original,
                    "retained original integrity failure"
                );
                ensure!(
                    render(&root, &input, &original).await?.0 == published,
                    "renderer produced a different immutable bundle"
                );
                repaired += 1;
            }
            println!("repaired={repaired}");
            publish(&root, &db).await
        }
    }
}
