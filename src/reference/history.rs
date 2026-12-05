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
    /// Amend a positive assertion at one effective instant while retaining later facts.
    /// Call with one key under the catalogue publication lock.
    pub async fn apply_bounded(
        &self,
        db: &mut PgConnection,
        effective_at: DateTime<Utc>,
        row: &impl Serialize,
    ) -> Result<()> {
        let Self {
            table,
            payload,
            matches,
            columns,
            values,
            ..
        } = self;
        let names = columns.join(",");
        let old = columns
            .iter()
            .map(|column| format!("h.{column}"))
            .collect::<Vec<_>>()
            .join(",");
        let new = values.join(",");
        let sql = format!(
            "WITH input AS ({payload}), current_fact AS MATERIALIZED (
                 SELECT lower(h.effective_during) since, upper(h.effective_during) until,
                    ROW({old}) IS NOT DISTINCT FROM ROW({new}) unchanged,
                    h.evidence_id=p.evidence_id same_evidence
                 FROM input p JOIN instrument.{table} h ON ({matches})
                 WHERE upper_inf(h.recorded_during) AND h.effective_during @> $2::timestamptz
             ), replaced AS (
                 UPDATE instrument.{table} h
                 SET recorded_during=tstzrange(lower(h.recorded_during),ops.publication_recorded_at(),'[)')
                 FROM input p,current_fact f WHERE ({matches}) AND upper_inf(h.recorded_during)
                   AND h.effective_during @> $2::timestamptz AND NOT (f.unchanged AND (f.since=$2 OR f.same_evidence))
                 RETURNING h.*
             ) INSERT INTO instrument.{table} ({names},evidence_id,effective_during)
             SELECT {old},h.evidence_id,tstzrange(lower(h.effective_during),$2,'[)')
             FROM replaced h WHERE lower(h.effective_during)<$2
             UNION ALL
             SELECT {new},p.evidence_id,tstzrange($2,coalesce(
                (SELECT until FROM current_fact),
                (SELECT min(lower(h.effective_during)) FROM instrument.{table} h
                 WHERE ({matches}) AND upper_inf(h.recorded_during) AND lower(h.effective_during)>$2)
             ),'[)') FROM input p WHERE NOT EXISTS (
                 SELECT FROM current_fact f WHERE f.unchanged AND (f.since=$2 OR f.same_evidence))",
        );
        sqlx::query(&sql)
            .bind(Json(row))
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
