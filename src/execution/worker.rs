use std::collections::HashSet;
use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
use chrono::Utc;
use sha2::{Digest, Sha256};
use sqlx::types::Json;
use tokio::sync::{Mutex, Semaphore, watch};
use uuid::Uuid;

use super::{
    Account, AccountReport, Broker, BrokerAction, Command, Denial, Dispatch, ExecutionStore,
    Lookup, PreSend, Principal, Projection, Quality, Receipt, Report, Response, Terms,
    store::{BROKER_TIMEOUT, append, authorize, lock_account, read_order},
};

const RECOVERY_LIMIT: i64 = 3;

#[cfg(test)]
#[path = "tests.rs"]
mod tests;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    Idle,
    Denied,
    Recorded,
    Unknown,
}

#[derive(Clone, Copy, Debug)]
pub struct StepProfile {
    pub result: Step,
    pub queued: Duration,
    pub arm: Duration,
    pub fence: Duration,
    pub broker: Duration,
    pub persist: Duration,
}

struct Armed {
    local_order: Uuid,
    fence: Uuid,
    generation: i64,
    publication: i64,
    request: Dispatch,
    queued: Duration,
}

pub struct Engine<B> {
    pub store: ExecutionStore,
    pub(super) broker: B,
    operator: Principal,
    intake: Semaphore,
    send: Mutex<()>,
}

impl<B: Broker> Engine<B> {
    pub fn new(store: ExecutionStore, broker: B, operator: Principal) -> Self {
        Self {
            store,
            broker,
            operator,
            intake: Semaphore::new(32),
            send: Mutex::new(()),
        }
    }

    pub async fn accept(&self, actor: Principal, command: Command) -> Result<Receipt> {
        self.accept_profile(actor, command)
            .await
            .map(|(receipt, _)| receipt)
    }

    pub async fn broker_account(
        &self,
        actor: Principal,
        account: Account,
        listing: Uuid,
        max_age: Duration,
    ) -> Result<AccountReport> {
        self.store
            .authorize_broker_read(actor, account, listing)
            .await?;
        let report =
            tokio::time::timeout(BROKER_TIMEOUT, self.broker.account_report(account, listing))
                .await
                .ok()
                .flatten()
                .ok_or(Denial::BrokerUnavailable)?;
        self.store
            .authorize_broker_read(actor, account, listing)
            .await?;
        if report.account != account
            || report.provider != self.store.route.provider.provider
            || report.positions.len() > 32
            || report.holdings.len() > 32
            || report.balances.len() > 32
        {
            return Err(Denial::BrokerConflict.into());
        }
        let age = (Utc::now() - report.observed_at)
            .to_std()
            .map_err(|_| Denial::BrokerConflict)?;
        if age > max_age {
            return Err(Denial::BrokerStale.into());
        }
        let mut balances = HashSet::new();
        let mut positions = HashSet::new();
        let mut holdings = HashSet::new();
        if report.balances.iter().any(|r| {
            r.currency.is_nil()
                || !balances.insert(r.currency)
                || [
                    r.available_funds,
                    r.available_margin,
                    r.utilized_margin,
                    r.margin_requirement,
                ]
                .into_iter()
                .flatten()
                .any(|v| v.scale > 18)
        }) || report.positions.iter().any(|p| {
            p.listing != listing
                || p.currency.is_nil()
                || p.quantity.scale > 18
                || !positions.insert(p.product.code())
        }) || report.holdings.iter().any(|h| {
            h.listing != listing
                || h.currency.is_nil()
                || h.quantity.scale > 18
                || h.quantity.coefficient < 0
                || !holdings.insert(h.listing)
        }) {
            return Err(Denial::BrokerConflict.into());
        }
        Ok(report)
    }

    pub async fn broker_order_history(
        &self,
        actor: Principal,
        account: Account,
        local_order: Uuid,
    ) -> Result<Vec<Report>> {
        let (projection, listing) = self
            .store
            .projection_and_listing(actor, account, local_order)
            .await?;
        let broker_order = projection.broker_order.ok_or(Denial::OrderUnavailable)?;
        let reports = tokio::time::timeout(
            BROKER_TIMEOUT,
            self.broker.lookup(Lookup {
                account,
                command: None,
                broker_order: Some(broker_order),
            }),
        )
        .await
        .ok()
        .flatten()
        .ok_or(Denial::BrokerUnavailable)?;
        self.store
            .authorize_broker_read(actor, account, listing)
            .await?;
        if reports.is_empty()
            || reports.len() > super::REPORT_LIMIT
            || reports.iter().enumerate().any(|(i, r)| {
                r.account != account
                    || r.listing != listing
                    || r.order != broker_order
                    || r.sequence != i as i64 + 1
            })
        {
            return Err(Denial::BrokerConflict.into());
        }
        Ok(reports)
    }

    pub async fn accept_profile(
        &self,
        actor: Principal,
        command: Command,
    ) -> Result<(Receipt, Duration)> {
        self.accept_detailed(actor, command)
            .await
            .map(|(receipt, profile)| (receipt, profile.resolve + profile.financial))
    }

    pub async fn accept_detailed(
        &self,
        actor: Principal,
        command: Command,
    ) -> Result<(Receipt, super::IntakeProfile)> {
        let _slot = self.intake.try_acquire().map_err(|_| Denial::Busy)?;
        self.store
            .accept(actor, command, self.broker.capabilities())
            .await
    }

    /// One bounded operating loop. Shutdown finishes the active bounded
    /// iteration. The next instance reconciles any persisted armed attempt.
    pub async fn run(&self, mut stop: watch::Receiver<bool>) -> Result<()> {
        while !*stop.borrow() {
            self.reconcile_next().await?;
            self.recover_report_gap().await?;
            if self.work_once().await?.result != Step::Idle {
                continue;
            }
            tokio::select! {
                result = stop.changed() => if result.is_err() { break; },
                _ = tokio::time::sleep(Duration::from_millis(25)) => (),
            }
        }
        Ok(())
    }

    pub async fn work_once(&self) -> Result<StepProfile> {
        let _send = self.send.lock().await;
        let start = Instant::now();
        let (step, work) = self.arm().await?;
        let mut profile = StepProfile {
            result: step,
            queued: Duration::ZERO,
            arm: start.elapsed(),
            fence: Duration::ZERO,
            broker: Duration::ZERO,
            persist: Duration::ZERO,
        };
        let Some(work) = work else {
            return Ok(profile);
        };
        profile.queued = work.queued;
        let fence_start = Instant::now();
        let response = match self.send_if_enabled(&work).await? {
            Some((result, broker_duration)) => {
                profile.broker = broker_duration;
                profile.fence = fence_start.elapsed().saturating_sub(broker_duration);
                result
            }
            None => {
                profile.result = Step::Denied;
                return Ok(profile);
            }
        };
        let persist = Instant::now();
        profile.result = self.persist_response(&work, response).await?;
        profile.persist = persist.elapsed();
        Ok(profile)
    }

    async fn send_if_enabled(&self, work: &Armed) -> Result<Option<(Response, Duration)>> {
        let a = work.request.account;
        let eligible: bool = sqlx::query_scalar(
            "SELECT execution.mutations_allowed() AND EXISTS(SELECT FROM execution.account a
                JOIN execution.dispatch_attempt d ON d.tenant=a.tenant AND d.account=a.id
                JOIN execution.command c ON c.id=d.command
                JOIN execution.orders o ON c.order_id=o.id
                JOIN execution.account_grant g
                    ON g.tenant=a.tenant AND g.account=a.id AND g.listing=o.listing AND g.principal=c.principal
                WHERE a.tenant=$1 AND a.id=$2 AND a.generation=$3 AND d.fence=$4
                AND c.state='armed' AND NOT g.revoked AND g.expires_at>clock_timestamp()
                AND CASE c.action WHEN 'place' THEN a.enabled AND g.may_place
                    WHEN 'amend' THEN a.enabled AND g.may_amend
                    WHEN 'cancel' THEN a.cancellations_enabled AND g.may_cancel ELSE false END
                AND (c.action='cancel' OR ((o.binding->>'session_end')::timestamptz>clock_timestamp()
                AND (o.binding->>'catalog_version')::bigint=ops.catalog_version()
                AND instrument.execution_mapping_current((o.binding->>'mapping')::uuid,o.listing,$5))))",
        ).bind(a.tenant).bind(a.id).bind(work.generation).bind(work.fence).bind(self.store.route.provider.capability)
          .fetch_one(&self.store.pool).await?;
        if !eligible
            || !matches!(work.request.action, BrokerAction::Cancel { .. })
                && !self.store.catalog_current(work.publication)
        {
            self.finish(work, "denied", "send_fence_closed", false)
                .await?;
            return Ok(None);
        }
        let start = Utc::now();
        let request = Dispatch {
            sent_at: start,
            ..work.request
        };
        let broker_start = Instant::now();
        let result = tokio::time::timeout(BROKER_TIMEOUT, self.broker.mutate(request)).await;
        Ok(Some((
            result.unwrap_or(Response::Unknown),
            broker_start.elapsed(),
        )))
    }

    async fn persist_response(&self, work: &Armed, response: Response) -> Result<Step> {
        match response {
            Response::Reports(reports) => {
                let applied = self
                    .store
                    .record(work.request.account, work.local_order, reports)
                    .await?;
                let resolved: bool = sqlx::query_scalar(
                    "SELECT state='resolved' FROM execution.command WHERE id=$1",
                )
                .bind(work.request.command)
                .fetch_one(&self.store.pool)
                .await?;
                if !applied || !resolved {
                    self.finish(work, "unknown", "report_incomplete", true)
                        .await?;
                    return Ok(Step::Unknown);
                }
                Ok(Step::Recorded)
            }
            Response::NotSent(reason) => {
                let text = match reason {
                    PreSend::Session => "session_unavailable",
                    PreSend::RateLimited => "rate_limited",
                };
                self.finish(work, "denied", text, false).await?;
                Ok(Step::Denied)
            }
            Response::Unknown => {
                self.finish(work, "unknown", "broker_outcome_unknown", true)
                    .await?;
                Ok(Step::Unknown)
            }
        }
    }

    async fn arm(&self) -> Result<(Step, Option<Armed>)> {
        let mut tx = self.store.pool.begin().await?;
        // Lock only the eligible account. Admission and evidence use the
        // same account-first order. An inherited attempt remains blocked.
        let row: Option<(Uuid, Uuid, bool, bool, i64)> = sqlx::query_as(
            "SELECT a.tenant,a.id,a.enabled,a.cancellations_enabled,a.generation FROM execution.account a
             JOIN LATERAL (
                SELECT accepted_at FROM execution.command WHERE account=a.id AND state='accepted'
                ORDER BY accepted_at,id LIMIT 1
             ) next ON true
             WHERE (SELECT execution.mutations_allowed()) AND a.provider=$1 AND NOT EXISTS (
                 SELECT FROM execution.command WHERE account=a.id AND state IN ('armed','unknown','escalated')
             )
             ORDER BY next.accepted_at,a.id LIMIT 1 FOR UPDATE OF a SKIP LOCKED",
        ).bind(self.store.route.provider.provider).fetch_optional(&mut *tx).await?;
        let Some((tenant, id, enabled, cancellations_enabled, generation)) = row else {
            return Ok((Step::Idle, None));
        };
        let a = Account { tenant, id };
        type Row = (
            Uuid,
            Uuid,
            Uuid,
            String,
            Option<Json<Terms>>,
            chrono::DateTime<Utc>,
        );
        let row: Option<Row> = sqlx::query_as(
            "SELECT c.id,c.order_id,c.principal,c.action,c.normalized,c.accepted_at
             FROM execution.command c WHERE c.account=$1 AND c.state='accepted'
             AND NOT EXISTS (SELECT FROM execution.command held WHERE held.account=c.account
                 AND held.state IN ('armed','unknown','escalated'))
             AND EXISTS (SELECT FROM execution.outbox e WHERE e.command=c.id AND e.kind='command_accepted')
             ORDER BY c.accepted_at,c.id LIMIT 1",
        ).bind(a.id).fetch_optional(&mut *tx).await?;
        let Some((command, order, actor, kind, terms, accepted_at)) = row else {
            return Ok((Step::Idle, None));
        };
        let (Json(mut p), Json(binding)) = read_order(&mut tx, a, order, true).await?;
        let eligible: Result<BrokerAction> = async {
            if !(if kind == "cancel" {
                cancellations_enabled
            } else {
                enabled
            }) {
                return Err(Denial::Disabled.into());
            }
            authorize(&mut tx, Principal(actor), a, binding.listing, &kind).await?;
            if kind != "place" && (p.status.terminal() || p.quality != Quality::Verified) {
                return Err(Denial::OrderUnavailable.into());
            }
            let profile = self.broker.capabilities();
            if kind != "cancel" {
                let current = self
                    .store
                    .binding(&mut tx, binding.instrument, binding.listing)
                    .await?;
                if !profile.permits(
                    current.asset.ok_or(Denial::Specification)?,
                    p.working.instruction,
                ) || p.working.reduce_from.is_some() && !profile.position_exit
                {
                    return Err(Denial::Unsupported.into());
                }
                if !binding.matches_route(current) {
                    return Err(Denial::StaleCatalog.into());
                }
            }
            match (kind.as_str(), terms, p.broker_order) {
                ("place", Some(Json(t)), None) => Ok(BrokerAction::Place {
                    side: p.side,
                    terms: t,
                }),
                ("amend", Some(Json(t)), Some(broker_order))
                    if profile.amend_total
                        && t.total > p.filled
                        && t.instruction.prices(p.side, p.working, t, p.status) =>
                {
                    Ok(BrokerAction::Amend {
                        broker_order,
                        terms: t,
                    })
                }
                ("cancel", None, Some(broker_order)) if profile.cancel => {
                    Ok(BrokerAction::Cancel { broker_order })
                }
                _ => Err(Denial::Unsupported.into()),
            }
        }
        .await;
        let action = match eligible {
            Ok(action) => action,
            Err(error) if error.is::<Denial>() => {
                let reason = error.to_string();
                sqlx::query(
                    "UPDATE execution.command SET state='denied',disposition=$2 WHERE id=$1",
                )
                .bind(command)
                .bind(reason)
                .execute(&mut *tx)
                .await?;
                append(
                    &mut tx,
                    &mut p,
                    Some(command),
                    "dispatch_denied",
                    "parity",
                    Utc::now(),
                    true,
                )
                .await?;
                tx.commit().await?;
                return Ok((Step::Denied, None));
            }
            Err(error) => return Err(error),
        };
        let fence = Uuid::new_v4();
        let request = serde_json::to_vec(&(1, a, command, &binding, action))?;
        sqlx::query(
            "INSERT INTO execution.dispatch_attempt VALUES($1,$2,$3,$4,$5,clock_timestamp(),$6)",
        )
        .bind(command)
        .bind(a.tenant)
        .bind(a.id)
        .bind(fence)
        .bind(generation)
        .bind(Sha256::digest(request).to_vec())
        .execute(&mut *tx)
        .await?;
        sqlx::query("UPDATE execution.command SET state='armed' WHERE id=$1")
            .bind(command)
            .execute(&mut *tx)
            .await?;
        let at = Utc::now();
        append(
            &mut tx,
            &mut p,
            Some(command),
            "dispatch_armed",
            "parity",
            at,
            true,
        )
        .await?;
        tx.commit().await?;
        Ok((
            Step::Recorded,
            Some(Armed {
                local_order: order,
                fence,
                generation,
                publication: binding.catalog_version,
                request: Dispatch {
                    account: a,
                    command,
                    listing: binding.listing,
                    currency: binding.currency,
                    quantity_scale: binding.precision.quantity_scale,
                    action,
                    sent_at: at,
                },
                queued: (at - accepted_at).to_std().unwrap_or_default(),
            }),
        ))
    }

    async fn finish(&self, work: &Armed, state: &str, reason: &str, uncertain: bool) -> Result<()> {
        let a = work.request.account;
        let mut tx = self.store.pool.begin().await?;
        lock_account(&mut tx, a, self.store.route.provider.provider).await?;
        let (Json(mut p), _) = read_order(&mut tx, a, work.local_order, true).await?;
        let changed = sqlx::query(
            "UPDATE execution.command c SET state=$3,disposition=$4
             WHERE c.id=$1 AND c.state='armed' AND EXISTS(SELECT FROM execution.dispatch_attempt d
                  WHERE d.command=c.id AND d.fence=$2)",
        )
        .bind(work.request.command)
        .bind(work.fence)
        .bind(state)
        .bind(reason)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if changed != 0 {
            if uncertain && p.quality != Quality::Conflicted {
                p.quality = Quality::Unknown;
            }
            append(
                &mut tx,
                &mut p,
                Some(work.request.command),
                reason,
                "parity",
                Utc::now(),
                true,
            )
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Trusted synthetic adapter ingress. Correlate only by a scoped,
    /// previously verified broker order identity.
    pub async fn receive(&self, report: Report) -> Result<bool> {
        let a = report.account;
        let mut order: Option<Uuid> = sqlx::query_scalar(
            "SELECT order_id FROM execution.external_order WHERE tenant=$1 AND account=$2 AND broker_order=$3",
        ).bind(a.tenant).bind(a.id).bind(report.order).fetch_optional(&self.store.pool).await?;
        // The laboratory profile echoes the validated command correlation
        // in source evidence. The account and order bindings still apply.
        if order.is_none()
            && let Some((command, _)) = report.outcome
        {
            order = sqlx::query_scalar(
                "SELECT order_id FROM execution.command WHERE id=$1 AND tenant=$2 AND account=$3
                 AND action='place' AND state IN ('armed','unknown','escalated')",
            )
            .bind(command)
            .bind(a.tenant)
            .bind(a.id)
            .fetch_optional(&self.store.pool)
            .await?;
        }
        if let Some(order) = order {
            return self.store.record(a, order, vec![report]).await;
        }
        if (1..=super::REPORT_LIMIT as i64).contains(&report.sequence) {
            let mut tx = self.store.pool.begin().await?;
            lock_account(&mut tx, a, self.store.route.provider.provider).await?;
            sqlx::query(
                "INSERT INTO execution.unattributed_report(tenant,account,broker_order,sequence,payload)
                 SELECT $1,$2,$3,$4,$5 WHERE (SELECT count(*) FROM execution.unattributed_report WHERE account=$2)<64
                 ON CONFLICT DO NOTHING",
            ).bind(a.tenant).bind(a.id).bind(report.order).bind(report.sequence).bind(Json(report))
             .execute(&mut *tx).await?;
            tx.commit().await?;
        }
        Ok(false)
    }

    /// Requery a known broker order after a gap, without performing a mutation.
    pub async fn recover_report_gap(&self) -> Result<Option<bool>> {
        let _send = self.send.lock().await;
        let next: Option<(Uuid, Uuid, Uuid, Uuid, i64)> = sqlx::query_as(
            "SELECT o.tenant,o.account,o.id,e.broker_order,(o.projection->>'broker_sequence')::bigint
             FROM execution.orders o JOIN execution.external_order e ON e.order_id=o.id
             JOIN execution.account a ON a.id=o.account
             WHERE o.projection->>'quality'='incomplete' AND a.provider=$1
             AND (SELECT count(*) FROM execution.report_recovery r WHERE r.order_id=o.id
                 AND r.frontier=(o.projection->>'broker_sequence')::bigint)<3
             AND NOT EXISTS(SELECT FROM execution.report_recovery r WHERE r.order_id=o.id
                 AND r.attempted_at>clock_timestamp()-interval '100 milliseconds')
             ORDER BY o.id LIMIT 1",
        ).bind(self.store.route.provider.provider).fetch_optional(&self.store.pool).await?;
        let Some((tenant, id, order, broker_order, frontier)) = next else {
            return Ok(None);
        };
        let account = Account { tenant, id };
        let mut tx = self.store.pool.begin().await?;
        lock_account(&mut tx, account, self.store.route.provider.provider).await?;
        let (Json(p), _) = read_order(&mut tx, account, order, true).await?;
        if p.broker_sequence != frontier || p.quality != Quality::Incomplete {
            return Ok(None);
        }
        let attempt = sqlx::query(
            "INSERT INTO execution.report_recovery(order_id,frontier,attempt)
             SELECT $1,$2,(count(*)+1)::smallint FROM execution.report_recovery WHERE order_id=$1 AND frontier=$2
             HAVING count(*)<3",
        ).bind(order).bind(frontier).execute(&mut *tx).await?.rows_affected();
        tx.commit().await?;
        if attempt == 0 {
            return Ok(None);
        }
        let lookup = Lookup {
            account,
            command: None,
            broker_order: Some(broker_order),
        };
        let reports = tokio::time::timeout(BROKER_TIMEOUT, self.broker.lookup(lookup))
            .await
            .ok()
            .flatten();
        if let Some(reports) = reports.filter(|r| !r.is_empty() && r.len() <= super::REPORT_LIMIT) {
            self.store.record(account, order, reports).await?;
        }
        let mut conn = self.store.pool.acquire().await?;
        let (Json(after), _) = read_order(&mut conn, account, order, false).await?;
        Ok(Some(after.quality == Quality::Verified))
    }

    pub async fn set_enabled(&self, actor: Principal, a: Account, enabled: bool) -> Result<()> {
        self.set_control(actor, a, enabled, false).await
    }

    pub async fn set_cancellations_enabled(
        &self,
        actor: Principal,
        a: Account,
        enabled: bool,
    ) -> Result<()> {
        self.set_control(actor, a, enabled, true).await
    }

    async fn set_control(
        &self,
        actor: Principal,
        a: Account,
        enabled: bool,
        cancel: bool,
    ) -> Result<()> {
        if actor != self.operator {
            return Err(Denial::Unauthorized.into());
        }
        let _send = self.send.lock().await;
        let mut tx = self.store.pool.begin().await?;
        lock_account(&mut tx, a, self.store.route.provider.provider).await?;
        let sql = if cancel {
            "UPDATE execution.account SET cancellations_enabled=$3,generation=generation+1 WHERE tenant=$1 AND id=$2"
        } else {
            "UPDATE execution.account SET enabled=$3,generation=generation+1 WHERE tenant=$1 AND id=$2"
        };
        sqlx::query(sql)
            .bind(a.tenant)
            .bind(a.id)
            .bind(enabled)
            .execute(&mut *tx)
            .await?;
        sqlx::query("INSERT INTO execution.audit(id,tenant,account,kind) VALUES($1,$2,$3,$4)")
            .bind(Uuid::new_v4())
            .bind(a.tenant)
            .bind(a.id)
            .bind(match (cancel, enabled) {
                (true, true) => "cancellations_enabled",
                (true, false) => "cancellations_disabled",
                (false, true) => "execution_enabled",
                (false, false) => "execution_disabled",
            })
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn reconcile_next(&self) -> Result<Option<bool>> {
        let _send = self.send.lock().await;
        let row: Option<(Uuid, Uuid, Uuid, Uuid, Json<Projection>)> = sqlx::query_as(
            "SELECT c.id,c.tenant,c.account,c.order_id,o.projection
             FROM execution.command c JOIN execution.orders o ON o.id=c.order_id
             JOIN execution.account a ON a.id=c.account
             WHERE (c.state IN ('armed','unknown') OR
                 (c.state='accepted' AND NOT (SELECT execution.mutations_allowed()))) AND a.provider=$1
             AND NOT EXISTS (SELECT FROM execution.reconciliation r WHERE r.command=c.id
                           AND r.attempted_at>clock_timestamp()-interval '100 milliseconds')
             ORDER BY c.accepted_at,c.id LIMIT 1",
        )
        .bind(self.store.route.provider.provider)
        .fetch_optional(&self.store.pool)
        .await?;
        let Some((command, tenant, id, order, Json(p))) = row else {
            return Ok(None);
        };
        let account = Account { tenant, id };
        let query = Lookup {
            account,
            broker_order: p.broker_order,
            command: self
                .broker
                .capabilities()
                .lookup_by_command
                .then_some(command),
        };
        let reports = tokio::time::timeout(BROKER_TIMEOUT, self.broker.lookup(query))
            .await
            .ok()
            .flatten();
        let admissible = reports.filter(|events| {
            events
                .iter()
                .any(|r| r.outcome.is_some_and(|(key, _)| key == command))
        });
        if let Some(reports) = admissible {
            self.store.record(account, order, reports).await?;
        }
        let mut tx = self.store.pool.begin().await?;
        lock_account(&mut tx, account, self.store.route.provider.provider).await?;
        let (Json(mut p), _) = read_order(&mut tx, account, order, true).await?;
        let state: String = sqlx::query_scalar("SELECT state FROM execution.command WHERE id=$1")
            .bind(command)
            .fetch_one(&mut *tx)
            .await?;
        let count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM execution.reconciliation WHERE command=$1")
                .bind(command)
                .fetch_one(&mut *tx)
                .await?;
        ensure!(
            count < RECOVERY_LIMIT || state == "escalated" || state == "resolved",
            "reconciliation budget invariant"
        );
        let resolved = state == "resolved";
        let escalation = !resolved && count + 1 >= RECOVERY_LIMIT;
        if count < RECOVERY_LIMIT {
            sqlx::query("INSERT INTO execution.reconciliation(id,command,result) VALUES($1,$2,$3)")
                .bind(Uuid::new_v4())
                .bind(command)
                .bind(if resolved {
                    "observed"
                } else if escalation {
                    "limit"
                } else {
                    "inconclusive"
                })
                .execute(&mut *tx)
                .await?;
            if !resolved {
                let state = if escalation { "escalated" } else { "unknown" };
                sqlx::query("UPDATE execution.command SET state=$2,disposition=$3 WHERE id=$1")
                    .bind(command)
                    .bind(state)
                    .bind(if escalation {
                        "manual_broker_evidence_required"
                    } else {
                        "lookup_inconclusive"
                    })
                    .execute(&mut *tx)
                    .await?;
                if p.quality != Quality::Conflicted {
                    p.quality = Quality::Unknown;
                }
            }
            append(
                &mut tx,
                &mut p,
                Some(command),
                if resolved {
                    "reconciled"
                } else if escalation {
                    "reconciliation_escalated"
                } else {
                    "reconciliation_inconclusive"
                },
                "parity",
                Utc::now(),
                true,
            )
            .await?;
        }
        tx.commit().await?;
        Ok(Some(resolved))
    }
}
