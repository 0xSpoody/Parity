//! Read-only logo delivery. Financial processing never calls the importer.
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    extract::{Path as Params, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use serde::{Deserialize, Serialize};
use tokio::{io::AsyncReadExt, sync::Semaphore};
use uuid::Uuid;

pub const SIZES: [u16; 3] = [64, 128, 256];
pub const MANIFEST: &str = "logos-v1.json";
pub const MAX_MANIFEST: u64 = 96 * 1024 * 1024;
pub const MAX_RENDITION: u64 = 300 * 1024;
pub const MAX_INPUT: usize = 1024 * 1024;

#[derive(Clone, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct Logos {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub light: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dark: Option<String>,
}

impl Logos {
    pub fn hashes(&self) -> impl Iterator<Item = &str> {
        [
            self.default.as_deref(),
            self.light.as_deref(),
            self.dark.as_deref(),
        ]
        .into_iter()
        .flatten()
    }
}

#[derive(Serialize, Deserialize)]
pub struct Manifest {
    pub version: u32,
    pub generation: Uuid,
    pub instruments: HashMap<Uuid, Logos>,
}

pub fn digest_shape(hash: &str) -> bool {
    hash.len() == 64
        && hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub fn bundle(root: &Path, hash: &str) -> PathBuf {
    root.join("webp").join(hash)
}

pub struct Store {
    root: PathBuf,
    manifest: Manifest,
    published: HashSet<String>,
    reads: Semaphore,
}

impl Store {
    pub fn open(root: &Path) -> Result<Arc<Self>> {
        let root = root
            .canonicalize()
            .context("resolve configured logo store")?;
        let file = std::fs::File::open(root.join(MANIFEST)).context("open logo manifest")?;
        ensure!(
            file.metadata()?.len() <= MAX_MANIFEST,
            "logo manifest bound"
        );
        let manifest: Manifest = serde_json::from_reader(std::io::BufReader::new(file))?;
        ensure!(
            manifest.version == 1 && !manifest.generation.is_nil(),
            "invalid logo manifest version"
        );
        let mut published = HashSet::new();
        for hashes in manifest.instruments.values().flat_map(Logos::hashes) {
            ensure!(digest_shape(hashes), "invalid manifest digest");
            published.insert(hashes.to_owned());
        }
        Ok(Arc::new(Self {
            root,
            manifest,
            published,
            reads: Semaphore::new(64),
        }))
    }

    pub fn logos(&self, instrument: Uuid) -> Option<&Logos> {
        self.manifest.instruments.get(&instrument)
    }

    pub fn router(self: Arc<Self>) -> Router {
        Router::new()
            .route("/assets/logos/{hash}/{size}", get(deliver))
            .with_state(self)
    }
}

async fn deliver(
    State(store): State<Arc<Store>>,
    Params((hash, filename)): Params<(String, String)>,
    headers: HeaderMap,
) -> Response {
    let missing = || (StatusCode::NOT_FOUND, [(header::CACHE_CONTROL, "no-store")]).into_response();
    let size = match filename.as_str() {
        "64.webp" => 64,
        "128.webp" => 128,
        "256.webp" => 256,
        _ => return missing(),
    };
    if !digest_shape(&hash) || !store.published.contains(&hash) {
        return missing();
    }
    let Ok(_permit) = store.reads.try_acquire() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [
                (header::CACHE_CONTROL, "no-store"),
                (header::RETRY_AFTER, "1"),
            ],
        )
            .into_response();
    };
    let Ok(file) = tokio::fs::File::open(bundle(&store.root, &hash).join(filename)).await else {
        return missing();
    };
    let tag = format!("\"{hash}-{size}\"");
    let cached = headers
        .get_all(header::IF_NONE_MATCH)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .any(|value| {
            value.split(',').map(str::trim).any(|candidate| {
                candidate == "*" || candidate.strip_prefix("W/").unwrap_or(candidate) == tag
            })
        });
    let cache = [
        (header::CACHE_CONTROL, "public, max-age=31536000, immutable"),
        (header::ETAG, tag.as_str()),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
    ];
    if cached {
        return (StatusCode::NOT_MODIFIED, cache).into_response();
    }
    let mut bytes = Vec::new();
    if file
        .take(MAX_RENDITION + 1)
        .read_to_end(&mut bytes)
        .await
        .is_err()
        || bytes.len() as u64 > MAX_RENDITION
        || bytes.get(8..12) != Some(b"WEBP")
    {
        return missing();
    }
    (cache, [(header::CONTENT_TYPE, "image/webp")], bytes).into_response()
}
