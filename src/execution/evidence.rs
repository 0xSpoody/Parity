use anyhow::{Result, ensure};
use chrono::Utc;
use sqlx::{Acquire, PgConnection, types::Json};
use uuid::Uuid;

use super::{
    Account, Binding, Disposition, ExecutionStore, Projection, Quality, REPORT_LIMIT, Rejection,
    Report, Status, Terms,
    store::{append, exact, lock_account, read_order, write_terms},
};

#[derive(Debug)]
struct InvalidEvidence;

impl std::fmt::Display for InvalidEvidence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("conflicting synthetic broker evidence")
    }
}

impl std::error::Error for InvalidEvidence {}

fn require(test: bool) -> Result<()> {
    if !test {
        return Err(InvalidEvidence.into());
    }
    Ok(())
}

impl ExecutionStore {
    pub(crate) async fn record(
        &self,
        account: Account,
        order: Uuid,
        reports: Vec<Report>,
    ) -> Result<bool> {
        ensure!(
            !reports.is_empty() && reports.len() <= REPORT_LIMIT,
            "invalid broker report batch length"
        );
        let mut tx = self.pool.begin().await?;
        lock_account(&mut tx, account, self.route.provider.provider).await?;
        let (Json(mut p), Json(b)) = read_order(&mut tx, account, order, true).await?;
        let mut inner = tx.begin().await?;
        match reduce(&mut inner, account, &mut p, &b, &reports).await {
            Ok(()) => inner.commit().await?,
            Err(error) if error.is::<InvalidEvidence>() => {
                inner.rollback().await?;
                let (Json(mut p), _) = read_order(&mut tx, account, order, true).await?;
                if p.quality != Quality::Conflicted {
                    p.quality = Quality::Conflicted;
                    append(
                        &mut tx,
                        &mut p,
                        None,
                        "evidence_conflict",
                        "parity",
                        Utc::now(),
                        true,
                    )
                    .await?;
                }
                // Retain the first nonidentical item even if a batch contained
                // earlier matching replays. All valid older evidence survives.
                for report in &reports {
                    let prior: Option<Json<Report>> = sqlx::query_scalar(
                        "SELECT payload FROM execution.broker_evidence WHERE order_id=$1 AND broker_sequence=$2",
                    ).bind(order).bind(report.sequence).fetch_optional(&mut *tx).await?;
                    if prior.as_ref().is_none_or(|old| old.0 != *report) {
                        let evidence = Json(serde_json::json!({"order": order, "report": report}));
                        sqlx::query(
                            "INSERT INTO execution.audit(id,tenant,account,kind,evidence)
                                     VALUES($1,$2,$3,'evidence_conflict',$4)",
                        )
                        .bind(Uuid::new_v4())
                        .bind(account.tenant)
                        .bind(account.id)
                        .bind(evidence)
                        .execute(&mut *tx)
                        .await?;
                    }
                }
                tx.commit().await?;
                return Ok(false);
            }
            Err(error) => return Err(error),
        }
        tx.commit().await?;
        Ok(true)
    }
}

async fn reduce(
    conn: &mut PgConnection,
    a: Account,
    p: &mut Projection,
    b: &Binding,
    reports: &[Report],
) -> Result<()> {
    let known_order = p.broker_order.unwrap_or(reports[0].order);
    let mut added = false;
    for report in reports {
        require(
            report.account == a
                && report.listing == b.listing
                && report.order == known_order
                && !report.order.is_nil()
                && (1..=REPORT_LIMIT as i64).contains(&report.sequence),
        )?;
        let inserted = sqlx::query(
            "INSERT INTO execution.broker_evidence(order_id,broker_sequence,payload,effective_at)
             VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING",
        )
        .bind(p.order)
        .bind(report.sequence)
        .bind(Json(report))
        .bind(report.effective_at)
        .execute(&mut *conn)
        .await?
        .rows_affected()
            != 0;
        if !inserted {
            let Json(prior): Json<Report> = sqlx::query_scalar(
                "SELECT payload FROM execution.broker_evidence WHERE order_id=$1 AND broker_sequence=$2",
            ).bind(p.order).bind(report.sequence).fetch_one(&mut *conn).await?;
            require(prior == *report)?;
        }
        added |= inserted;
    }
    if !added || p.quality == Quality::Conflicted {
        return Ok(());
    }
    let pending: Vec<Json<Report>> = sqlx::query_scalar(
        "SELECT payload FROM execution.broker_evidence WHERE order_id=$1 AND broker_sequence>$2
         ORDER BY broker_sequence LIMIT 128",
    )
    .bind(p.order)
    .bind(p.broker_sequence)
    .fetch_all(&mut *conn)
    .await?;
    for Json(report) in pending {
        if report.sequence != p.broker_sequence + 1 {
            if p.quality != Quality::Incomplete {
                p.quality = Quality::Incomplete;
                append(conn, p, None, "broker_gap", "parity", Utc::now(), true).await?;
            }
            break;
        }
        apply(conn, a, p, b, report).await?;
    }
    Ok(())
}

async fn apply(
    conn: &mut PgConnection,
    a: Account,
    p: &mut Projection,
    b: &Binding,
    r: Report,
) -> Result<()> {
    require(p.broker_order.is_none_or(|order| order == r.order))?;
    require(
        b.valid_terms(r.terms)
            && r.terms.instruction == p.working.instruction
            && r.terms.reduce_from == p.working.reduce_from
            && r.cumulative >= 0
            && r.cumulative <= r.terms.total,
    )?;
    require(
        r.remaining
            == if r.status.terminal() {
                0
            } else {
                r.terms.total - r.cumulative
            },
    )?;
    require(match r.status {
        Status::Registered
        | Status::AwaitingTrigger
        | Status::Triggered
        | Status::Working
        | Status::Rejected => r.cumulative == 0,
        Status::Partial => r.cumulative > 0 && r.cumulative < r.terms.total,
        Status::Filled => r.cumulative == r.terms.total,
        Status::Canceled | Status::Expired => r.cumulative < r.terms.total,
        Status::Unreported => false,
    })?;
    require(
        !p.status.terminal() || (r.status == p.status && r.terms == p.working && r.fill.is_none()),
    )?;
    require(match r.status {
        Status::Registered => matches!(p.status, Status::Unreported | Status::Registered),
        Status::AwaitingTrigger => matches!(p.status, Status::Registered | Status::AwaitingTrigger),
        Status::Triggered => matches!(p.status, Status::AwaitingTrigger | Status::Triggered),
        Status::Working => matches!(
            p.status,
            Status::Registered | Status::Triggered | Status::Working
        ),
        Status::Rejected => matches!(p.status, Status::Unreported | Status::Rejected),
        _ => p.status != Status::Unreported,
    })?;
    require(p.venue_order.is_none() || p.venue_order == r.venue_order)?;
    let stop = p.working.instruction.order_type.is_stop();
    match r.trigger_observed {
        Some(price) => require(
            stop && p.status == Status::AwaitingTrigger
                && r.status == Status::Triggered
                && r.outcome.is_none()
                && r.fill.is_none()
                && b.valid_price(r.terms.instruction, price)
                && p.working.triggered(p.side, price),
        )?,
        None => {
            require(r.status != Status::Triggered || p.status == Status::Triggered)?;
            require(r.status != Status::AwaitingTrigger || stop)?;
            require(!stop || !r.status.activated() || p.status.activated())?;
        }
    }

    let mut outcome = None;
    let changed = r.terms_revision != p.terms_revision;
    if let Some((command, disposition)) = r.outcome {
        let state: Option<(String, bool, Option<Json<Terms>>)> = sqlx::query_as(
            "SELECT action,state IN ('armed','unknown','escalated') OR
                (state='accepted' AND NOT execution.mutations_allowed()),normalized
             FROM execution.command WHERE id=$1 AND order_id=$2",
        )
        .bind(command)
        .bind(p.order)
        .fetch_optional(&mut *conn)
        .await?;
        let Some((action, attributable, terms)) = state else {
            return Err(InvalidEvidence.into());
        };
        require(attributable)?;
        require(match (action.as_str(), disposition) {
            ("place", Disposition::Accepted) => {
                p.broker_sequence == 0 && r.status == Status::Registered && r.terms == p.working
            }
            ("place", Disposition::Rejected(_)) => {
                p.broker_sequence == 0 && r.status == Status::Rejected && r.terms == p.working
            }
            ("amend", Disposition::Accepted) => {
                p.broker_sequence > 0
                    && changed
                    && terms.is_some_and(|v| v.0 == r.terms)
                    && !r.status.terminal()
                    && r.terms
                        .instruction
                        .prices(p.side, p.working, r.terms, p.status)
                    && r.status == p.status
            }
            ("cancel", Disposition::Accepted) => {
                p.broker_sequence > 0 && !changed && r.status == Status::Canceled
            }
            (_, Disposition::Rejected(_)) => {
                p.broker_sequence > 0 && !changed && r.status == p.status
            }
            _ => false,
        })?;
        if p.broker_sequence == 0 {
            // An external broker key already bound to a different local order
            // is conflicting evidence, never reassignment.
            let inserted = sqlx::query(
                "INSERT INTO execution.external_order VALUES($1,$2,$3,$4)
                                        ON CONFLICT DO NOTHING",
            )
            .bind(a.tenant)
            .bind(a.id)
            .bind(p.order)
            .bind(r.order)
            .execute(&mut *conn)
            .await?
            .rows_affected();
            require(inserted == 1 && r.terms_revision == 1)?;
            p.broker_order = Some(r.order);
        }
        let description = match disposition {
            Disposition::Accepted => "broker_accepted",
            Disposition::Rejected(Rejection::Margin) => "broker_margin_rejected",
            Disposition::Rejected(Rejection::AlreadyClosed) => "broker_already_closed",
            Disposition::Rejected(Rejection::InvalidTotal) => "broker_invalid_total",
            Disposition::Rejected(Rejection::Funds) => "broker_insufficient_funds",
            Disposition::Rejected(Rejection::Product) => "broker_product_rejected",
            Disposition::Rejected(Rejection::PositionChanged) => "broker_position_changed",
            Disposition::Rejected(Rejection::TriggerAmendment) => {
                "broker_trigger_amendment_rejected"
            }
        };
        sqlx::query("UPDATE execution.command SET state='resolved',disposition=$2 WHERE id=$1")
            .bind(command)
            .bind(description)
            .execute(&mut *conn)
            .await?;
        outcome = Some(command);
    } else {
        require(p.broker_sequence > 0 && !changed)?;
    }
    if changed {
        require(r.terms_revision == p.terms_revision + 1 && r.fill.is_none())?;
        write_terms(
            conn,
            b,
            p.order,
            r.terms_revision,
            Some(r.sequence),
            r.terms,
        )
        .await?;
        p.terms_revision = r.terms_revision;
        p.working = r.terms;
    } else {
        require(r.terms == p.working)?;
    }
    if let Some(fill) = r.fill {
        require(
            !fill.id.is_nil()
                && fill.quantity > 0
                && fill.quantity % b.lot == 0
                && b.valid_price(r.terms.instruction, fill.price)
                && p.working.price_allowed(p.side, fill.price)
                && (!stop || p.status.activated()),
        )?;
        // The profile identifies reports by scope + sequence and fills by
        // scope + fill ID. The exact same report was removed before reduction.
        let old: Option<(sqlx::types::BigDecimal, sqlx::types::BigDecimal)> = sqlx::query_as(
            "SELECT quantity,price FROM execution.fill WHERE order_id=$1 AND fill_id=$2",
        )
        .bind(p.order)
        .bind(fill.id)
        .fetch_optional(&mut *conn)
        .await?;
        let quantity = exact(fill.quantity, b.precision.quantity_scale);
        let price = exact(fill.price, b.precision.price_scale);
        if let Some((prior_quantity, prior_price)) = old {
            require(prior_quantity == quantity && prior_price == price)?;
        } else {
            p.filled = p.filled.checked_add(fill.quantity).ok_or(InvalidEvidence)?;
            sqlx::query("INSERT INTO execution.fill VALUES($1,$2,$3,$4,$5)")
                .bind(p.order)
                .bind(fill.id)
                .bind(r.sequence)
                .bind(quantity)
                .bind(price)
                .execute(&mut *conn)
                .await?;
        }
    }
    require(p.filled == r.cumulative)?;
    p.status = r.status;
    p.venue_order = r.venue_order;
    p.reported_filled = r.cumulative;
    p.broker_sequence = r.sequence;
    let uncertain: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM execution.command WHERE order_id=$1 AND state IN ('unknown','escalated'))",
    ).bind(p.order).fetch_one(&mut *conn).await?;
    p.quality = if uncertain {
        Quality::Unknown
    } else {
        Quality::Verified
    };
    append(
        conn,
        p,
        outcome,
        "broker_report",
        "synthetic_broker",
        r.effective_at,
        true,
    )
    .await
}
