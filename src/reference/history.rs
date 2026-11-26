use anyhow::Result;
use serde::Serialize;
use sqlx::{PgConnection, types::Json};

use chrono::{DateTime, Utc};

pub(crate) struct History {
    pub table: &'static str,
    pub payload: &'static str,
    // Matching key predicates may reference generated columns or nullable input.
    pub matches: &'static str,
    pub columns: &'static [&'static str],
    pub values: &'static [&'static str],
    pub present: &'static str,
}

impl History {
    pub async fn insert_new(
        &self,
        db: &mut PgConnection,
        effective_at: DateTime<Utc>,
        rows: &impl Serialize,
    ) -> Result<()> {
        let Self {
            table,
            payload,
            columns,
            values,
            present,
            ..
        } = self;
        let names = columns.join(",");
        let new = values.join(",");
        let sql = format!(
            "WITH input AS ({payload})
             INSERT INTO instrument.{table} ({names},evidence_id,effective_during)
             SELECT {new},p.evidence_id,tstzrange($2,NULL,'[)') FROM input p WHERE ({present})"
        );
        sqlx::query(&sql)
            .bind(Json(rows))
            .bind(effective_at)
            .execute(db)
            .await?;
        Ok(())
    }

    pub async fn close(
        &self,
        db: &mut PgConnection,
        effective_at: DateTime<Utc>,
        rows: &impl Serialize,
    ) -> Result<u64> {
        let Self {
            table,
            payload,
            matches,
            columns,
            values,
            present,
        } = self;
        let old = columns
            .iter()
            .map(|c| format!("h.{c}"))
            .collect::<Vec<_>>()
            .join(",");
        let new = values.join(",");
        let sql = format!(
            "WITH input AS ({payload})
             UPDATE instrument.{table} h
             SET recorded_during=tstzrange(lower(h.recorded_during),(SELECT ops.publication_recorded_at()),'[)')
             FROM input p
             WHERE ({matches}) AND upper_inf(h.recorded_during) AND h.effective_during @> $2::timestamptz
               AND (NOT ({present}) OR ROW({old}) IS DISTINCT FROM ROW({new}))"
        );
        Ok(sqlx::query(&sql)
            .bind(Json(rows))
            .bind(effective_at)
            .execute(db)
            .await?
            .rows_affected())
    }

    pub async fn insert(
        &self,
        db: &mut PgConnection,
        effective_at: DateTime<Utc>,
        rows: &impl Serialize,
    ) -> Result<()> {
        let Self {
            table,
            payload,
            matches,
            columns,
            values,
            present,
        } = self;
        let names = columns.join(",");
        let old = columns
            .iter()
            .map(|c| format!("h.{c}"))
            .collect::<Vec<_>>()
            .join(",");
        let new = values.join(",");
        let sql = format!(
            "WITH input AS ({payload})
             INSERT INTO instrument.{table} ({names},evidence_id,effective_during)
             SELECT {old},h.evidence_id,tstzrange(lower(h.effective_during),$2,'[)')
             FROM input p JOIN instrument.{table} h ON ({matches})
               AND upper(h.recorded_during)=(SELECT ops.publication_recorded_at())
               AND h.effective_during @> $2::timestamptz AND lower(h.effective_during) < $2
             UNION ALL
             SELECT {new},p.evidence_id,tstzrange($2,upper(prior.effective_during),'[)')
             FROM input p LEFT JOIN instrument.{table} prior ON (
                 {prior_matches}
                 AND upper(prior.recorded_during)=(SELECT ops.publication_recorded_at())
                 AND prior.effective_during @> $2::timestamptz)
             WHERE ({present}) AND NOT EXISTS (
                 SELECT FROM instrument.{table} h WHERE ({matches}) AND upper_inf(h.recorded_during)
                   AND h.effective_during @> $2::timestamptz)",
            prior_matches = matches.replace("h.", "prior.")
        );
        sqlx::query(&sql)
            .bind(Json(rows))
            .bind(effective_at)
            .execute(db)
            .await?;
        Ok(())
    }

    pub async fn apply(
        &self,
        db: &mut PgConnection,
        effective_at: DateTime<Utc>,
        rows: &impl Serialize,
    ) -> Result<u64> {
        let closed = self.close(db, effective_at, rows).await?;
        self.insert(db, effective_at, rows).await?;
        Ok(closed)
    }
}

pub(super) const METHODOLOGY: History = History {
    table: "benchmark_methodology",
    payload: "SELECT * FROM jsonb_to_recordset($1) AS j(benchmark_id uuid,evidence_id uuid,
               category text,methodology_revision text,methodology_ref text)",
    matches: "h.benchmark_id=p.benchmark_id",
    columns: &["benchmark_id", "category", "revision", "methodology_ref"],
    values: &[
        "p.benchmark_id",
        "p.category",
        "p.methodology_revision",
        "p.methodology_ref",
    ],
    present: "true",
};

pub(super) const MEMBERSHIP: History = History {
    table: "index_constituent",
    payload: "SELECT * FROM jsonb_to_recordset($1) AS j(benchmark_id uuid,member_id uuid,
              evidence_id uuid,weight numeric,present boolean)",
    matches: "h.benchmark_id=p.benchmark_id AND h.member_id=p.member_id",
    columns: &["benchmark_id", "member_id", "weight"],
    values: &["p.benchmark_id", "p.member_id", "p.weight"],
    present: "p.present",
};

pub(super) const SPECIFICATION: History = History {
    table: "contract_specification",
    payload: "SELECT * FROM jsonb_to_recordset($1) AS j(instrument_id uuid,kind text,
              expiry_date date,last_trade_at timestamptz,strike numeric,exercise_style text,
              lot_size numeric,multiplier numeric,quantity_freeze numeric,settlement_method text,
              settlement_currency_id uuid,evidence_id uuid)",
    matches: "h.contract_id=p.instrument_id",
    columns: &[
        "contract_id",
        "kind",
        "expiry_date",
        "last_trade_at",
        "strike",
        "exercise_style",
        "lot_size",
        "multiplier",
        "quantity_freeze",
        "settlement_method",
        "settlement_currency_id",
    ],
    values: &[
        "p.instrument_id",
        "p.kind",
        "p.expiry_date",
        "p.last_trade_at",
        "p.strike",
        "p.exercise_style",
        "p.lot_size",
        "p.multiplier",
        "p.quantity_freeze",
        "p.settlement_method",
        "p.settlement_currency_id",
    ],
    present: "true",
};

pub(super) const TERMS: History = History {
    table: "listing_terms",
    payload: "SELECT * FROM jsonb_to_recordset($1) AS j(listing_id uuid,quote_currency_id uuid,
              price_scale smallint,quantity_scale smallint,price_tick numeric,quantity_step numeric,evidence_id uuid)",
    matches: "h.listing_id=p.listing_id",
    columns: &["listing_id", "quote_currency_id", "price_scale", "quantity_scale", "price_tick", "quantity_step"],
    values: &["p.listing_id", "p.quote_currency_id", "p.price_scale", "p.quantity_scale", "p.price_tick", "p.quantity_step"],
    present: "true",
};

pub(super) const LIFECYCLE: History = History {
    table: "lifecycle",
    payload: "SELECT * FROM jsonb_to_recordset($1) AS j(instrument_id uuid,listing_id uuid,
              status text,reason text,evidence_id uuid)",
    matches: "h.instrument_id=p.instrument_id AND h.listing_key=p.listing_id",
    columns: &["instrument_id", "listing_id", "status", "reason"],
    values: &["p.instrument_id", "p.listing_id", "p.status", "p.reason"],
    present: "true",
};
