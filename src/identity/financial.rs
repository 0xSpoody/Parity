//! Identity resolves the actor. Financial domains still enforce their own grants.
use super::{Error, Identity, Result};
use crate::{
    execution::{Account, ExecutionStore, OrderView, Principal},
    history::{Access, HistoricalReader, Page, ReadRequest},
    portfolio::{
        Accounting, JournalEntry, PortfolioStore, Scope,
        analytics::{
            Classification, HistoricalRequest, HistoricalValuation, Scenario, ScenarioResult,
            exposures, scenario,
        },
    },
};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant, timeout},
};
use uuid::Uuid;
use zeroize::Zeroizing;

pub async fn orders(
    identity: &Identity,
    store: &ExecutionStore,
    access: &str,
    account: Account,
    after: Uuid,
    order: Option<Uuid>,
    limit: i64,
) -> Result<Vec<OrderView>> {
    let actor = identity.financial_principal(access).await?;
    store
        .mobile_orders(actor, account, after, order, limit)
        .await
        .map_err(|_| Error::Denied)
}

pub async fn portfolio_revision(
    identity: &Identity,
    store: &PortfolioStore,
    access: &str,
    scope: Scope,
) -> Result<i64> {
    let actor = identity.financial_principal(access).await?;
    store
        .authorized_revision(scope, actor)
        .await
        .map_err(|_| Error::Denied)
}

pub async fn holdings(
    identity: &Identity,
    store: &PortfolioStore,
    access: &str,
    scope: Scope,
) -> Result<(i64, Accounting)> {
    let actor = identity.financial_principal(access).await?;
    store
        .snapshot(scope, actor)
        .await
        .map_err(|_| Error::Denied)
}

pub async fn transactions(
    identity: &Identity,
    store: &PortfolioStore,
    access: &str,
    scope: Scope,
    after: i64,
    limit: u16,
) -> Result<(i64, Vec<JournalEntry>)> {
    let actor = identity.financial_principal(access).await?;
    store
        .history(scope, actor, after, limit)
        .await
        .map_err(|_| Error::Denied)
}

/// The host constructs analytical evidence using existing book and source grants.
pub async fn portfolio_valuation(
    identity: &Identity,
    store: &PortfolioStore,
    access: &str,
    request: HistoricalRequest<'_>,
) -> Result<HistoricalValuation> {
    let actor = identity.financial_principal(access).await?;
    let report = store
        .historical_valuation(actor, request)
        .await
        .map_err(|_| Error::Denied)?;
    if identity.financial_principal(access).await?.0 != actor.0 {
        return Err(Error::Denied);
    }
    Ok(report)
}

pub async fn portfolio_scenario(
    identity: &Identity,
    store: &PortfolioStore,
    access: &str,
    request: HistoricalRequest<'_>,
    classifications: &[Classification],
    shock: Scenario<'_>,
) -> Result<ScenarioResult> {
    let valuation = portfolio_valuation(identity, store, access, request).await?;
    let scoped = exposures(&valuation, classifications).map_err(|_| Error::Denied)?;
    scenario(&scoped, shock).map_err(|_| Error::Denied)
}

/// The trusted host resolves the scope bound to the financial principal. The
/// history reader separately checks source grants and cursor bindings.
pub async fn historical_page<F, Fut>(
    identity: &Identity,
    reader: &impl HistoricalReader,
    access: &str,
    authorize: F,
    request: ReadRequest,
    cursor: Option<&str>,
) -> Result<Page>
where
    F: FnOnce(Principal) -> Fut,
    Fut: Future<Output = Result<Access>>,
{
    let actor = identity.financial_principal(access).await?;
    let scope = authorize(actor).await?;
    let page = reader
        .read(&scope, request, cursor)
        .await
        .map_err(|_| Error::Denied)?;
    if identity.financial_principal(access).await?.0 != actor.0 {
        return Err(Error::Denied);
    }
    Ok(page)
}

const RECHECK: Duration = Duration::from_secs(1);
const LEASE: Duration = Duration::from_secs(2);

/// Check before sending each private frame. The writer also awaits revocation.
/// The check closure must revalidate the domain grants and source entitlements.
pub struct PrivateLease {
    valid_until: watch::Receiver<Option<Instant>>,
    task: JoinHandle<()>,
}

impl PrivateLease {
    pub async fn start<F, Fut>(
        identity: Arc<Identity>,
        access: Zeroizing<String>,
        grants: F,
    ) -> Result<Self>
    where
        F: Fn(Principal) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send,
    {
        let grants = Arc::new(grants);
        let verify = move || {
            let identity = identity.clone();
            let access = access.clone();
            let check = grants.clone();
            async move {
                let actor = identity.financial_principal(&access).await?;
                check(actor).await
            }
        };
        let first = Instant::now();
        timeout(RECHECK, verify())
            .await
            .map_err(|_| Error::Unavailable)??;
        let (send, valid_until) = watch::channel(Some(first + LEASE));
        let task = tokio::spawn(async move {
            let mut until = first + LEASE;
            loop {
                tokio::select! {
                    _ = send.closed() => return,
                    _ = tokio::time::sleep(RECHECK) => (),
                }
                let start = Instant::now();
                if start >= until
                    || !matches!(timeout(RECHECK, verify()).await, Ok(Ok(())))
                    || Instant::now() >= until
                {
                    let _ = send.send(None);
                    return;
                }
                until = start + LEASE;
                if send.send(Some(until)).is_err() {
                    return;
                }
            }
        });
        Ok(Self { valid_until, task })
    }

    pub fn valid(&self) -> bool {
        self.valid_until
            .borrow()
            .is_some_and(|expiry| expiry > Instant::now())
    }

    pub async fn revoked(&mut self) {
        loop {
            let end = *self.valid_until.borrow_and_update();
            let Some(end) = end else { return };
            tokio::select! {
                _ = tokio::time::sleep_until(end) => return,
                changed = self.valid_until.changed() => if changed.is_err() { return; },
            }
        }
    }
}

impl Drop for PrivateLease {
    fn drop(&mut self) {
        self.task.abort();
    }
}
