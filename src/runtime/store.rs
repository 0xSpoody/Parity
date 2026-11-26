use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use arc_swap::ArcSwap;
use sqlx::PgConnection;
use tokio::sync::Mutex;

use super::{Catalog, Limits, ProviderRoute, load};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefreshFailure {
    Read,
    Validation,
    Interrupted,
    OutOfOrder,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Freshness {
    Empty(Option<RefreshFailure>),
    Current,
    RefreshFailed(RefreshFailure),
    EffectiveBoundary,
    TooOld,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refresh {
    Installed,
    AlreadyCurrent,
}

#[derive(Clone, Copy, Debug)]
pub struct RefreshReport {
    pub outcome: Refresh,
    pub publication: i64,
    pub read_time: Duration,
    pub build_time: Duration,
    pub swap_time: Duration,
}

#[derive(Default)]
struct State {
    catalog: Option<Arc<Catalog>>,
    failure: Option<RefreshFailure>,
}

/// A single authoritative database lineage per store. Switching database or
/// route configuration requires a fresh store and reacquiring canonical IDs.
pub struct CatalogStore {
    state: ArcSwap<State>,
    writer: Arc<Mutex<()>>,
    limits: Limits,
    routes: Arc<[ProviderRoute]>,
}

impl CatalogStore {
    pub fn new(limits: Limits, routes: Vec<ProviderRoute>) -> Self {
        Self {
            state: ArcSwap::from_pointee(State::default()),
            writer: Arc::new(Mutex::new(())),
            limits,
            routes: routes.into(),
        }
    }
    /// Discovery may keep and use an older immutable generation for display.
    pub fn current(&self) -> Option<Arc<Catalog>> {
        self.state.load().catalog.clone()
    }

    pub fn freshness(&self, max_age: Duration) -> Freshness {
        freshness(&self.state.load(), max_age)
    }

    /// Format or capability is never an entitlement. Callers also need an
    /// independent permission, eligibility and operation-time check.
    pub fn acquire_fresh(&self, max_age: Duration) -> std::result::Result<Arc<Catalog>, Freshness> {
        let state = self.state.load();
        match freshness(&state, max_age) {
            Freshness::Current => Ok(state
                .catalog
                .as_ref()
                .expect("fresh state has a snapshot")
                .clone()),
            value => Err(value),
        }
    }

    pub async fn refresh(&self, db: &mut PgConnection) -> Result<RefreshReport> {
        let slot = self.writer.clone().lock_owned().await;
        let mut attempt = Attempt {
            store: self,
            prior: self.state.load_full(),
            failure: Some(RefreshFailure::Interrupted),
        };
        let reading = Instant::now();
        let (version, data) = match load::read(db, self.limits).await {
            Ok(snapshot) => snapshot,
            Err(error) => {
                attempt.failure = Some(RefreshFailure::Read);
                return Err(error.context("read consistent runtime catalog projection"));
            }
        };
        let read_time = reading.elapsed();
        let routes = self.routes.clone();
        let limits = self.limits;
        let result = tokio::task::spawn_blocking(move || {
            let start = Instant::now();
            let result = Catalog::build(version, data, &routes, limits);
            (slot, result, start.elapsed())
        })
        .await
        .context("runtime catalog build task stopped")?;
        // The refresh slot remains held through publication, even when the
        // caller drops a running blocking build.
        let (_slot, candidate, build_time) = result;
        attempt.failure = Some(RefreshFailure::Validation);
        let candidate = candidate?;
        attempt.failure = Some(RefreshFailure::OutOfOrder);
        let (outcome, swap_time) = self.install(candidate)?;
        attempt.failure = None;
        Ok(RefreshReport {
            outcome,
            publication: version.publication,
            read_time,
            build_time,
            swap_time,
        })
    }

    fn failed(&self, prior: &Arc<State>, failure: RefreshFailure) {
        self.state.compare_and_swap(
            prior,
            Arc::new(State {
                catalog: prior.catalog.clone(),
                failure: Some(failure),
            }),
        );
    }

    /// Called under the sole writer slot. The monotone check also protects
    /// against restores or a connection accidentally routed at a lagging node.
    pub(super) fn install(&self, candidate: Catalog) -> Result<(Refresh, Duration)> {
        let current = self.state.load();
        let incoming = candidate.version();
        if let Some(prior) = &current.catalog {
            let prior = prior.version();
            ensure!(
                incoming.publication >= prior.publication
                    && incoming.effective_at >= prior.effective_at,
                "out-of-order catalog version or effective projection time"
            );
            if incoming.publication == prior.publication
                && incoming.effective_at == prior.effective_at
            {
                if current.failure.is_some() {
                    self.state.store(Arc::new(State {
                        catalog: current.catalog.clone(),
                        failure: None,
                    }));
                }
                return Ok((Refresh::AlreadyCurrent, Duration::ZERO));
            }
        }
        let state = Arc::new(State {
            catalog: Some(Arc::new(candidate)),
            failure: None,
        });
        let start = Instant::now();
        let retired = self.state.swap(state);
        let swap = start.elapsed();
        // Keep a last-reader free outside the measured atomic pointer change.
        drop(current);
        drop(retired);
        Ok((Refresh::Installed, swap))
    }
}

struct Attempt<'a> {
    store: &'a CatalogStore,
    prior: Arc<State>,
    failure: Option<RefreshFailure>,
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        if let Some(failure) = self.failure {
            self.store.failed(&self.prior, failure);
        }
    }
}

fn freshness(state: &State, max_age: Duration) -> Freshness {
    let Some(catalog) = &state.catalog else {
        return Freshness::Empty(state.failure);
    };
    if let Some(failure) = state.failure {
        return Freshness::RefreshFailed(failure);
    }
    let version = catalog.version();
    let age = version.observed.elapsed();
    if version.next_transition.is_some_and(|boundary| {
        (boundary - version.effective_at)
            .to_std()
            .is_ok_and(|remaining| age >= remaining)
    }) {
        return Freshness::EffectiveBoundary;
    }
    if age >= max_age {
        return Freshness::TooOld;
    }
    Freshness::Current
}
