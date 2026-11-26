use std::time::Instant;

use serde::Serialize;
use serde_json::{Value, json};
use sqlx::{Arguments, PgConnection, postgres::PgArguments, types::Json};
use uuid::Uuid;

const DESTINATION: &str = "id,namespace_id,scope_kind,target_kind,scope_venue_id,scope_segment_id,
    value,instrument_id,listing_id,listing_segment_id,is_primary,evidence_id,effective_during,
    recorded_during,publication_version,closed_by_publication_version,standard,series_code";

const VARIANTS: [&str; 5] = ["heap", "btree", "gist", "exclusions", "foreign_keys"];

fn ms(now: Instant) -> f64 {
    now.elapsed().as_secs_f64() * 1_000.0
}

pub async fn run(db: &mut PgConnection) {
    if !super::stats::enabled() {
        return;
    }
    sqlx::query("RESET ROLE").execute(&mut *db).await.unwrap();
    sqlx::raw_sql(
        "CREATE TEMP TABLE sample_identifiers AS
         SELECT * FROM instrument.identifier_assignment WHERE standard='generic' AND is_primary
         AND upper_inf(recorded_during) ORDER BY id LIMIT 6000",
    )
    .execute(&mut *db)
    .await
    .unwrap();
    let definitions: Vec<(String, String)> = sqlx::query_as(
        "SELECT contype::text,pg_get_constraintdef(oid) FROM pg_constraint
         WHERE conrelid='instrument.identifier_assignment'::regclass AND contype IN ('x','f')
         ORDER BY conname",
    )
    .fetch_all(&mut *db)
    .await
    .unwrap();
    lookup_plans(db).await;
    // Disposable logged clones isolate added costs; no constraint is disabled on the catalog.
    for repeat in 1..=3 {
        for variant in VARIANTS {
            sqlx::raw_sql(
                "CREATE TABLE parity_perf.alias_probe (
                LIKE instrument.identifier_assignment INCLUDING GENERATED INCLUDING CONSTRAINTS)",
            )
            .execute(&mut *db)
            .await
            .unwrap();
            if variant != "heap" {
                sqlx::raw_sql(
                    "ALTER TABLE parity_perf.alias_probe ADD PRIMARY KEY(id);
                     CREATE INDEX ON parity_perf.alias_probe(instrument_id,namespace_id)",
                )
                .execute(&mut *db)
                .await
                .unwrap();
            }
            if variant == "gist" {
                sqlx::raw_sql("SET search_path=pg_catalog,reference;
                    CREATE INDEX ON parity_perf.alias_probe USING gist
                        (value,namespace_id,scope_key,(coalesce(series_code::text,'') COLLATE \"C\"),effective_during,recorded_during);
                    CREATE INDEX ON parity_perf.alias_probe USING gist (listing_id,namespace_id,effective_during,recorded_during)
                      WHERE is_primary;
                    CREATE INDEX ON parity_perf.alias_probe USING gist (instrument_id,effective_during,recorded_during)
                      WHERE standard='isin';
                    RESET search_path")
                    .execute(&mut *db).await.unwrap();
            } else if ["exclusions", "foreign_keys"].contains(&variant) {
                for (kind, def) in &definitions {
                    if kind == "x" || variant == "foreign_keys" {
                        sqlx::raw_sql(&format!("ALTER TABLE parity_perf.alias_probe ADD {def}"))
                            .execute(&mut *db)
                            .await
                            .unwrap();
                    }
                }
            }
            let sql = format!(
                "EXPLAIN (ANALYZE,BUFFERS,WAL,FORMAT JSON)
                 INSERT INTO parity_perf.alias_probe({DESTINATION})
                   SELECT {DESTINATION} FROM pg_temp.sample_identifiers"
            );
            let mut tx = sqlx::Connection::begin(&mut *db).await.unwrap();
            let start = Instant::now();
            let plan: Value = sqlx::query_scalar(&sql).fetch_one(&mut *tx).await.unwrap();
            let client = ms(start);
            let constraints = Instant::now();
            sqlx::query("SET CONSTRAINTS ALL IMMEDIATE")
                .execute(&mut *tx)
                .await
                .unwrap();
            let deferred = ms(constraints);
            tx.rollback().await.unwrap();
            println!(
                "IDENTIFIER_PROBE {variant} {repeat} {}",
                json!({"client_ms":client,"deferred_ms":deferred,"plan":plan})
            );
            sqlx::query("DROP TABLE parity_perf.alias_probe")
                .execute(&mut *db)
                .await
                .unwrap();
        }
    }

    transport(db).await;
    sqlx::raw_sql("DROP TABLE pg_temp.sample_identifiers; SET ROLE parity_migrator")
        .execute(db)
        .await
        .unwrap();
}

async fn lookup_plans(db: &mut PgConnection) {
    let sample: Value = sqlx::query_scalar(
        "SELECT jsonb_agg(to_jsonb(s)) FROM (SELECT listing_id,namespace_id,value
            FROM pg_temp.sample_identifiers ORDER BY id LIMIT 300) s",
    )
    .fetch_one(&mut *db)
    .await
    .unwrap();
    // Both queries find changed aliases for the same input without touching durable state.
    for (mode, probe) in [
        ("join", "SELECT h.id FROM input i JOIN instrument.identifier_assignment h
                   ON h.listing_id=i.listing_id AND h.namespace_id=i.namespace_id AND h.is_primary
                  WHERE upper_inf(h.recorded_during) AND h.effective_during @> $2::timestamptz
                    AND h.value IS DISTINCT FROM i.value"),
        ("keyed", "SELECT h.id FROM input i LEFT JOIN LATERAL (
                     SELECT candidate.id,candidate.value FROM instrument.identifier_assignment candidate
                     WHERE candidate.listing_id=i.listing_id AND candidate.namespace_id=i.namespace_id
                       AND candidate.is_primary AND upper_inf(candidate.recorded_during)
                       AND candidate.effective_during @> $2::timestamptz LIMIT 1
                   ) h ON true WHERE h.value IS DISTINCT FROM i.value"),
    ] {
        let sql = format!("EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) WITH input AS (
            SELECT * FROM jsonb_to_recordset($1) AS s(listing_id uuid,namespace_id uuid,value text)) {probe}");
        let plan: Value = sqlx::query_scalar(&sql).bind(Json(&sample)).bind(super::at(4))
            .fetch_one(&mut *db).await.unwrap();
        assert_eq!(plan[0]["Plan"]["Actual Rows"].as_f64(), Some(0.0));
        println!("IDENTIFIER_LOOKUP_PLAN {mode} {plan}");
    }
}

#[derive(sqlx::FromRow, Serialize)]
struct WireRow {
    listing_id: Uuid,
    value: String,
}

async fn transport(db: &mut PgConnection) {
    let rows: Vec<WireRow> =
        sqlx::query_as("SELECT listing_id,value FROM pg_temp.sample_identifiers ORDER BY id")
            .fetch_all(&mut *db)
            .await
            .unwrap();

    sqlx::query("CREATE TEMP TABLE identifier_wire (listing_id uuid, value text)")
        .execute(&mut *db)
        .await
        .unwrap();
    // Warm the driver and make the no-payload lower bound explicit.
    for repeat in 1..=3 {
        let round_trip = Instant::now();
        for _ in 0..20 {
            sqlx::query("SELECT 1").execute(&mut *db).await.unwrap();
        }
        let round_trip_ms = ms(round_trip) / 20.0;
        let start = Instant::now();
        let listings: Vec<_> = rows.iter().map(|r| r.listing_id).collect();
        let values: Vec<_> = rows.iter().map(|r| r.value.as_str()).collect();
        let mut arrays = PgArguments::default();
        arrays.add(listings).unwrap();
        arrays.add(values).unwrap();
        let array_arg_ms = ms(start);
        let start = Instant::now();
        let mut json_args = PgArguments::default();
        json_args.add(Json(&rows)).unwrap();
        let json_arg_ms = ms(start);
        let start = Instant::now();
        let mut csv = csv::WriterBuilder::new()
            .has_headers(false)
            .from_writer(Vec::new());
        for row in &rows {
            csv.serialize(row).unwrap();
        }
        let data = csv.into_inner().unwrap();
        let csv_arg_ms = ms(start);
        for (label, sql, args, arg_ms) in [
            (
                "arrays",
                "INSERT INTO pg_temp.identifier_wire SELECT * FROM unnest($1::uuid[], $2::text[])",
                arrays,
                array_arg_ms,
            ),
            (
                "jsonb",
                "INSERT INTO pg_temp.identifier_wire SELECT * FROM jsonb_to_recordset($1) AS j(listing_id uuid,value text)",
                json_args,
                json_arg_ms,
            ),
        ] {
            let started = Instant::now();
            let result = sqlx::query_with(sql, args).execute(&mut *db).await.unwrap();
            assert_eq!(result.rows_affected(), rows.len() as u64);
            println!(
                "IDENTIFIER_WIRE {label} {repeat} {}",
                json!({"rows":rows.len(),"encode_ms":arg_ms,
                "send_and_execute_ms":ms(started),"round_trip_ms":round_trip_ms})
            );
            sqlx::query("TRUNCATE pg_temp.identifier_wire")
                .execute(&mut *db)
                .await
                .unwrap();
        }
        let started = Instant::now();
        let mut copy = db
            .copy_in_raw("COPY pg_temp.identifier_wire FROM STDIN (FORMAT csv)")
            .await
            .unwrap();
        copy.send(data.as_slice()).await.unwrap();
        assert_eq!(copy.finish().await.unwrap(), rows.len() as u64);
        println!(
            "IDENTIFIER_WIRE copy {repeat} {}",
            json!({"rows":rows.len(),"encode_ms":csv_arg_ms,
            "send_and_execute_ms":ms(started),"round_trip_ms":round_trip_ms,"bytes":data.len()})
        );
        sqlx::query("TRUNCATE pg_temp.identifier_wire")
            .execute(&mut *db)
            .await
            .unwrap();
    }
    sqlx::query("DROP TABLE pg_temp.identifier_wire")
        .execute(db)
        .await
        .unwrap();
}
