use std::{
    collections::{HashMap, HashSet},
    path::Path,
};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, FromRow, PgConnection, types::Json};
use uuid::Uuid;

use crate::{
    catalog_acquisition::VerifiedCapture,
    database,
    input::{CheckedRead, code, valid_isin},
};

use super::{audit::MEMBERS, history::MEMBERSHIP};

const FORMAT: &str = "nse-index-members-v1";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Enrollment {
    benchmark: Uuid,
    segment: Uuid,
    expected_members: i32,
    evidence: Uuid,
}

pub async fn enroll(db: &mut PgConnection, dataset: Uuid, review: &Enrollment) -> Result<()> {
    let added = sqlx::query(
        "INSERT INTO source.index_membership_feed(dataset_id,benchmark_id,segment_id,expected_members,evidence_id)
         SELECT d.id,b.instrument_id,s.id,$4,e.id FROM source.dataset d
         JOIN source.provider p ON p.id=d.provider_id AND p.code='nse-indices'
         JOIN instrument.benchmark b ON b.instrument_id=$2
         JOIN reference.segment s ON s.id=$3 JOIN reference.venue v ON v.id=s.venue_id AND v.code='NSE'
         JOIN source.evidence e ON e.id=$5 AND e.basis='observed'
         JOIN source.artifact a ON a.id=e.artifact_id AND a.dataset_id<>d.id
         JOIN source.dataset review ON review.id=a.dataset_id
         WHERE d.id=$1 AND EXISTS (
             SELECT FROM source.dataset_permission r WHERE r.dataset_id=review.id
               AND r.scope_code='internal' AND r.use_code='publish' AND r.decision='allow'
               AND upper_inf(r.recorded_during) AND r.effective_during @> statement_timestamp()
         )
         ON CONFLICT(dataset_id) DO UPDATE SET evidence_id=excluded.evidence_id
         WHERE (index_membership_feed.benchmark_id,index_membership_feed.segment_id,index_membership_feed.expected_members)
             = (excluded.benchmark_id,excluded.segment_id,excluded.expected_members)",
    )
    .bind(dataset)
    .bind(review.benchmark)
    .bind(review.segment)
    .bind(review.expected_members)
    .bind(review.evidence)
    .execute(db)
    .await?;
    ensure!(
        added.rows_affected() == 1,
        "index enrollment requires an NSE benchmark scope and independent evidence"
    );
    Ok(())
}

#[derive(Serialize)]
struct Member {
    line: i64,
    symbol: String,
    series: String,
    isin: String,
}

fn parse(bytes: &[u8], expected: i32) -> Result<Vec<Member>> {
    let mut csv = csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .from_reader(CheckedRead::new(bytes));
    ensure!(
        csv.headers()?.iter().eq(MEMBERS.split(',')),
        "unrecognized index member header"
    );
    let mut rows = Vec::new();
    let mut isins = HashSet::new();
    let mut symbols = HashSet::new();
    for row in csv.records() {
        let row = row?;
        let line = i64::try_from(row.position().context("missing member line")?.line())?;
        ensure!(
            row.iter().all(|field| !field.is_empty()
                && field.len() <= 512
                && !field.chars().any(char::is_control))
                && code(&row[3])
                && row[2].len() <= 64
                && valid_isin(&row[4]),
            "invalid index member at line {line}"
        );
        ensure!(
            isins.insert(row[4].to_owned())
                && symbols.insert((row[2].to_owned(), row[3].to_owned())),
            "duplicate index membership key at line {line}"
        );
        rows.push(Member {
            line,
            symbol: row[2].to_owned(),
            series: row[3].to_owned(),
            isin: row[4].to_owned(),
        });
        ensure!(
            rows.len() <= expected as usize,
            "index capture exceeds reviewed membership count"
        );
    }
    ensure!(
        rows.len() == expected as usize,
        "incomplete index membership snapshot"
    );
    Ok(rows)
}

#[derive(FromRow)]
struct Feed {
    benchmark_id: Uuid,
    segment_id: Uuid,
    expected_members: i32,
    maximum_inactive_rows: i64,
}

#[derive(Serialize)]
pub struct Receipt {
    members: usize,
    added: usize,
    removed: usize,
    version: i64,
}

#[derive(Serialize)]
struct Fact {
    benchmark_id: Uuid,
    member_id: Uuid,
    evidence_id: Uuid,
    present: bool,
}

pub async fn publish(
    db: &mut PgConnection,
    dataset: Uuid,
    archive: &Path,
) -> Result<Option<Receipt>> {
    let Some(feed) = sqlx::query_as::<_, Feed>(
        "SELECT f.benchmark_id,f.segment_id,f.expected_members,s.maximum_inactive_rows
         FROM source.index_membership_feed f JOIN source.catalog_sync_policy s USING(dataset_id)
         WHERE f.dataset_id=$1 AND s.enabled AND NOT s.suspended",
    )
    .bind(dataset)
    .fetch_optional(&mut *db)
    .await?
    else {
        return Ok(None);
    };
    let Some(capture) = VerifiedCapture::current(db, dataset).await? else {
        return Ok(None);
    };
    if capture.receipted(db, dataset, FORMAT).await? {
        return Ok(None);
    }
    let rows = parse(
        &capture.read(archive, dataset, 1024 * 1024).await?,
        feed.expected_members,
    )?;
    let mut tx = db.begin().await?;
    let revision = capture
        .acquired_at
        .to_rfc3339_opts(SecondsFormat::Micros, true);
    let artifact = capture.register(&mut tx, dataset, FORMAT).await?;
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO ops.ingestion_run(dataset_id,artifact_id,importer_version) VALUES($1,$2,$3) RETURNING id",
    ).bind(dataset).bind(artifact).bind(FORMAT).fetch_one(&mut *tx).await?;
    let (version, replay): (i64, bool) =
        sqlx::query_as("SELECT version,is_replay FROM ops.begin_publication($1)")
            .bind(run)
            .fetch_one(&mut *tx)
            .await?;
    if replay {
        tx.rollback().await?;
        return Ok(None);
    }
    let prior: Option<(Uuid, DateTime<Utc>)> = sqlx::query_as(
        "SELECT last_run_id,cursor_value::timestamptz FROM ops.checkpoint WHERE dataset_id=$1 AND stream_code=$2",
    ).bind(dataset).bind(FORMAT).fetch_optional(&mut *tx).await?;
    ensure!(
        prior.is_none_or(|(_, effective)| capture.acquired_at > effective),
        "index capture did not advance"
    );

    let resolved: Vec<(i64, Uuid)> = sqlx::query_as(
        "SELECT j.line,i.id FROM jsonb_to_recordset($1) AS j(line bigint,symbol text,series text,isin text)
         JOIN instrument.identifier_assignment a ON a.value=j.isin AND a.standard='isin'
           AND upper_inf(a.recorded_during) AND a.effective_during @> $3
         JOIN instrument.active_investment i ON i.id=a.instrument_id AND i.kind='equity'
         JOIN instrument.listing l ON l.instrument_id=i.id AND l.segment_id=$2
         JOIN instrument.identifier_assignment s ON s.listing_id=l.id AND s.standard='symbol_series'
           AND s.value=j.symbol AND s.series_code=j.series AND upper_inf(s.recorded_during) AND s.effective_during @> $3",
    ).bind(Json(&rows)).bind(feed.segment_id).bind(capture.acquired_at).fetch_all(&mut *tx).await?;
    let identities: HashSet<_> = resolved.iter().map(|(_, id)| *id).collect();
    let lines: HashSet<_> = resolved.iter().map(|(line, _)| *line).collect();
    ensure!(
        resolved.len() == rows.len() && identities.len() == rows.len() && lines.len() == rows.len(),
        "unresolved or ambiguous canonical index members"
    );

    let old: HashMap<Uuid, Uuid> = sqlx::query_as::<_, (Uuid, Uuid)>(
        "SELECT c.member_id,a.dataset_id FROM instrument.index_constituent c
         JOIN source.evidence e ON e.id=c.evidence_id JOIN source.artifact a ON a.id=e.artifact_id
         WHERE c.benchmark_id=$1 AND upper_inf(c.recorded_during) AND c.effective_during @> $2",
    )
    .bind(feed.benchmark_id)
    .bind(capture.acquired_at)
    .fetch_all(&mut *tx)
    .await?
    .into_iter()
    .collect();
    let removed: Vec<_> = old
        .iter()
        .filter(|(member, _)| !identities.contains(member))
        .collect();
    ensure!(
        removed.len() as i64 <= feed.maximum_inactive_rows
            && removed.iter().all(|(_, origin)| **origin == dataset),
        "index snapshot would withdraw independent evidence or exceed reviewed churn"
    );
    let mut facts = Vec::new();
    let new: Vec<_> = resolved
        .into_iter()
        .filter(|(_, member)| !old.contains_key(member))
        .collect();
    let evidence =
        database::evidence(&mut tx, artifact, new.iter().map(|(line, _)| *line as u64)).await?;
    facts.extend(new.iter().map(|(line, member)| Fact {
        benchmark_id: feed.benchmark_id,
        member_id: *member,
        evidence_id: evidence[&(*line as u64)],
        present: true,
    }));
    if !removed.is_empty() {
        let support: Uuid = sqlx::query_scalar(
            "INSERT INTO source.evidence(artifact_id,locator,basis) VALUES($1,'complete-membership-snapshot','observed') RETURNING id",
        ).bind(artifact).fetch_one(&mut *tx).await?;
        facts.extend(removed.iter().map(|(member, _)| Fact {
            benchmark_id: feed.benchmark_id,
            member_id: **member,
            evidence_id: support,
            present: false,
        }));
    }
    MEMBERSHIP
        .apply(&mut tx, capture.acquired_at, &facts)
        .await?;
    sqlx::query(
        "INSERT INTO ops.index_membership_capture(run_id,dataset_id,generation) VALUES($1,$2,$3)",
    )
    .bind(run)
    .bind(dataset)
    .bind(capture.generation)
    .execute(&mut *tx)
    .await?;
    crate::catalog_report::record(
        &mut tx,
        run,
        serde_json::json!({
            "received":rows.len(),"validated":rows.len(),"conflicts":0,"quarantined":0,
            "snapshot_kind":"full","snapshot_completeness":"reviewed-count-matched",
            "membership_added":new.len(),"membership_removed":removed.len(),"matched_instruments":1
        }),
    )
    .await?;
    sqlx::query("SELECT ops.finish_publication($1,$2,$3,$4)")
        .bind(rows.len() as i64)
        .bind(FORMAT)
        .bind(revision)
        .bind(prior.map(|(run, _)| run))
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Some(Receipt {
        members: rows.len(),
        added: new.len(),
        removed: removed.len(),
        version,
    }))
}

#[cfg(test)]
mod tests {
    use super::{MEMBERS, parse};

    #[test]
    fn native_membership_rejects_an_unclosed_final_quoted_field() {
        let row = "Synthetic Other,Test,OTHER,EQ,\"XS0000000009";
        let complete = format!("{MEMBERS}\n{row}\"\n");
        assert_eq!(parse(complete.as_bytes(), 1).unwrap().len(), 1);
        let truncated = format!("{MEMBERS}\n{row}");
        assert!(parse(truncated.as_bytes(), 1).is_err());
    }
}
