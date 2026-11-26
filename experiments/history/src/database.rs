use std::{
    borrow::Cow,
    fmt::Write as _,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use clap::ValueEnum;
use reqwest::Client;
use serde_json::Value;
use sqlx::{
    Connection, PgConnection,
    postgres::{PgConnectOptions, PgSslMode},
};

use crate::model::{Row, iso};

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum Engine {
    Clickhouse,
    Timescale,
    Quest,
}

#[derive(Clone, Copy)]
pub enum Table {
    Observations,
    Candles,
}

impl Table {
    pub fn name(self) -> &'static str {
        match self {
            Self::Observations => "history_observations",
            Self::Candles => "history_candles",
        }
    }
}

#[derive(Clone)]
pub struct Database {
    pub engine: Engine,
    http: Client,
    write: Option<PgConnectOptions>,
    bulk: bool,
    http_write_url: Cow<'static, str>,
}

impl Database {
    pub fn new(engine: Engine) -> Result<Self> {
        let restored = std::env::var("PARITY_HISTORY_LAB_RESTORED").as_deref() == Ok("1");
        let write = match engine {
            Engine::Clickhouse => None,
            Engine::Quest | Engine::Timescale => Some(
                PgConnectOptions::new()
                    .host("127.0.0.1")
                    .port(if matches!(engine, Engine::Quest) {
                        58812
                    } else {
                        55430
                    })
                    .username("parity_history")
                    .password(
                        &std::env::var("PARITY_HISTORY_LAB_PASSWORD")
                            .context("missing lab password")?,
                    )
                    .database(if matches!(engine, Engine::Quest) {
                        "qdb"
                    } else if restored {
                        "parity_history_restore"
                    } else {
                        "postgres"
                    })
                    .ssl_mode(PgSslMode::Disable),
            ),
        };
        let http = Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(25))
            .build()?;
        Ok(Self {
            engine,
            http,
            write,
            bulk: std::env::var("PARITY_HISTORY_LAB_BULK").as_deref() == Ok("1"),
            http_write_url: Cow::Borrowed(match engine {
                Engine::Clickhouse => "http://127.0.0.1:58123/",
                Engine::Quest => "http://127.0.0.1:59000/write",
                Engine::Timescale => "",
            }),
        })
    }

    // Use a disposable loopback proxy for exactly one receipt-loss test.
    pub fn with_receipt_proxy(mut self, port: u16) -> Result<Self> {
        ensure!(
            self.bulk && port >= 1024,
            "invalid bulk receipt-proxy configuration"
        );
        match self.engine {
            Engine::Timescale => self.write = self.write.map(|options| options.port(port)),
            Engine::Clickhouse => {
                self.http_write_url =
                    Cow::Owned(format!("http://127.0.0.1:{port}/?wait_end_of_query=1"));
            }
            Engine::Quest => {
                self.http_write_url = Cow::Owned(format!("http://127.0.0.1:{port}/write"));
            }
        }
        Ok(self)
    }

    pub async fn session(&self) -> Result<Session> {
        let pg = if let Some(options) = &self.write {
            Some(
                tokio::time::timeout(Duration::from_secs(4), PgConnection::connect_with(options))
                    .await??,
            )
        } else {
            None
        };
        Ok(Session {
            db: self.clone(),
            pg,
            stage_created: false,
            serialization_us: 0,
        })
    }

    async fn request(&self, sql: &str, rows: Option<Vec<u8>>) -> Result<String> {
        let response = match self.engine {
            Engine::Clickhouse => {
                let mut request = self
                    .http
                    .post(self.http_write_url.as_ref())
                    .basic_auth(
                        "parity_history",
                        Some(std::env::var("PARITY_HISTORY_LAB_PASSWORD")?),
                    )
                    .query(&[
                        (
                            "database",
                            if std::env::var("PARITY_HISTORY_LAB_RESTORED").as_deref() == Ok("1") {
                                "parity_history_restore"
                            } else {
                                "parity_history"
                            },
                        ),
                        ("max_execution_time", "20"),
                    ]);
                request = if let Some(rows) = rows {
                    request.query(&[("query", sql)]).body(rows)
                } else {
                    request.body(sql.to_string())
                };
                request.send().await?
            }
            Engine::Quest => {
                self.http
                    .get("http://127.0.0.1:59000/exec")
                    .basic_auth(
                        "parity_history",
                        Some(std::env::var("PARITY_HISTORY_LAB_PASSWORD")?),
                    )
                    .query(&[("query", sql)])
                    .header("Statement-Timeout", "20000")
                    .send()
                    .await?
            }
            Engine::Timescale => unreachable!(),
        };
        let status = response.status();
        let body = response.text().await?;
        ensure!(
            status.is_success(),
            "{status}: {}",
            body.chars().take(900).collect::<String>()
        );
        Ok(body)
    }
}

pub struct Session {
    db: Database,
    pg: Option<PgConnection>,
    stage_created: bool,
    pub serialization_us: u128,
}

impl Session {
    pub async fn execute(&mut self, sql: &str) -> Result<()> {
        match self.db.engine {
            Engine::Timescale => {
                tokio::time::timeout(
                    Duration::from_secs(25),
                    sqlx::raw_sql(sql).execute(self.pg.as_mut().unwrap()),
                )
                .await??;
            }
            _ => {
                self.db.request(sql, None).await?;
            }
        }
        Ok(())
    }

    pub async fn schema(&mut self) -> Result<()> {
        if matches!(self.db.engine, Engine::Timescale) {
            self.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
                .await?;
        }
        for table in [Table::Observations, Table::Candles] {
            let name = table.name();
            let series = "series";
            match self.db.engine {
                Engine::Timescale => {
                    let days = if matches!(table, Table::Candles) {
                        90
                    } else {
                        7
                    };
                    self.execute(&format!("CREATE TABLE {name} (ts timestamptz NOT NULL,id bigint NOT NULL,rev bigint NOT NULL,series bigint NOT NULL,kind bigint NOT NULL,ticks numeric(20,0),units numeric(39,0),detail text NOT NULL,PRIMARY KEY(ts,id,rev)); SELECT create_hypertable('{name}', by_range('ts', INTERVAL '{days} days')); CREATE INDEX {name}_series ON {name} ({series},ts DESC,id DESC,rev DESC)")).await?;
                }
                Engine::Quest => {
                    self.execute(&format!("CREATE TABLE {name} (ts TIMESTAMP,id LONG,rev LONG,series LONG,kind LONG,ticks DECIMAL(20,0),units DECIMAL(39,0),detail VARCHAR) TIMESTAMP(ts) PARTITION BY MONTH WAL DEDUP SKIP KEYS(ts,id,rev)")).await?;
                }
                Engine::Clickhouse => {
                    self.execute(&format!("CREATE TABLE {name} (ts DateTime64(6,'UTC') CODEC(Delta,ZSTD),id Int64,rev Int64,series Int64,kind Int64,ticks Nullable(Decimal(20,0)),units Nullable(Decimal(39,0)),detail String CODEC(ZSTD)) ENGINE=ReplacingMergeTree ORDER BY (series,ts,id,rev) PARTITION BY toYYYYMM(ts) SETTINGS fsync_after_insert=1, fsync_part_directory=1")).await?;
                }
            }
        }
        Ok(())
    }

    pub async fn insert(&mut self, table: Table, rows: &[Row]) -> Result<usize> {
        let name = table.name();
        let serialization = Instant::now();
        match self.db.engine {
            Engine::Timescale => {
                let encoded = tsv(rows);
                self.serialization_us = serialization.elapsed().as_micros();
                let conn = self.pg.as_mut().unwrap();
                if self.db.bulk && !self.stage_created {
                    // Observations and candles share the same physical column order and types.
                    sqlx::raw_sql(&format!(
                        "CREATE TEMP TABLE lab_stage (LIKE {name}) ON COMMIT DELETE ROWS"
                    ))
                    .execute(&mut *conn)
                    .await?;
                    self.stage_created = true;
                }
                let mut transaction = conn.begin().await?;
                if !self.db.bulk {
                    sqlx::raw_sql(&format!(
                        "CREATE TEMP TABLE lab_stage (LIKE {name}) ON COMMIT DROP"
                    ))
                    .execute(&mut *transaction)
                    .await?;
                }
                let mut copy = transaction.copy_in_raw("COPY lab_stage FROM STDIN").await?;
                copy.send(encoded.as_bytes()).await?;
                copy.finish().await?;
                let applied = sqlx::raw_sql(&format!(
                    "INSERT INTO {name} SELECT * FROM lab_stage ON CONFLICT (ts,id,rev) DO NOTHING"
                ))
                .execute(&mut *transaction)
                .await?
                .rows_affected() as usize;
                transaction.commit().await?;
                Ok(applied)
            }
            Engine::Quest if self.db.bulk => {
                let body = line_protocol(name, rows)?;
                self.serialization_us = serialization.elapsed().as_micros();
                let response = self
                    .db
                    .http
                    .post(self.db.http_write_url.as_ref())
                    .basic_auth(
                        "parity_history",
                        Some(std::env::var("PARITY_HISTORY_LAB_PASSWORD")?),
                    )
                    .header("Content-Type", "text/plain")
                    .body(body)
                    .send()
                    .await?;
                let status = response.status();
                ensure!(status.as_u16() == 204, "QuestDB batch rejected ({status})");
                Ok(rows.len())
            }
            Engine::Quest => {
                let mut sql = format!("INSERT INTO {name} VALUES ");
                for (n, r) in rows.iter().enumerate() {
                    if n != 0 {
                        sql.push(',');
                    }
                    write!(
                        sql,
                        "(CAST({} AS TIMESTAMP),{},{},{},{},{},{},'{}')",
                        r.ts,
                        r.id,
                        r.rev,
                        r.series,
                        r.kind,
                        decimal(r.ticks.as_deref()),
                        decimal(r.units.as_deref()),
                        r.detail.replace('\'', "''")
                    )?;
                }
                self.serialization_us = serialization.elapsed().as_micros();
                let conn = self.pg.as_mut().unwrap();
                tokio::time::timeout(Duration::from_secs(25), sqlx::raw_sql(&sql).execute(conn))
                    .await??;
                Ok(rows.len())
            }
            Engine::Clickhouse => {
                if self.db.bulk {
                    let body = row_binary(rows)?;
                    self.serialization_us = serialization.elapsed().as_micros();
                    let sql =
                        format!("INSERT INTO {name} SETTINGS async_insert=0 FORMAT RowBinary");
                    self.db.request(&sql, Some(body)).await?;
                    return Ok(rows.len());
                }
                let sql = format!(
                    "INSERT INTO {name} SETTINGS async_insert=0,date_time_input_format='best_effort' FORMAT JSONEachRow"
                );
                let mut body = String::new();
                for r in rows {
                    writeln!(
                        body,
                        "{}",
                        serde_json::json!({
                            "ts":iso(r.ts),"id":r.id,"rev":r.rev,"series":r.series,
                            "kind":r.kind,"ticks":r.ticks,"units":r.units,"detail":r.detail,
                        })
                    )?;
                }
                self.serialization_us = serialization.elapsed().as_micros();
                self.db.request(&sql, Some(body.into_bytes())).await?;
                Ok(rows.len())
            }
        }
    }

    pub async fn scalar(&mut self, sql: &str) -> Result<String> {
        self.strings(sql)
            .await?
            .into_iter()
            .next()
            .context("missing row")?
            .into_iter()
            .next()
            .flatten()
            .context("missing scalar")
    }

    pub async fn strings(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
        match self.db.engine {
            Engine::Timescale => {
                use sqlx::Row as _;
                Ok(tokio::time::timeout(
                    Duration::from_secs(25),
                    sqlx::query(sql).fetch_all(self.pg.as_mut().unwrap()),
                )
                .await??
                .into_iter()
                .map(|row| (0..row.len()).map(|i| row.try_get(i)).collect())
                .collect::<Result<_, sqlx::Error>>()?)
            }
            Engine::Quest | Engine::Clickhouse => {
                let all: Vec<Vec<Value>> = if matches!(self.db.engine, Engine::Quest) {
                    let response = self.db.request(sql, None).await?;
                    let mut reply: Value = serde_json::from_str(&response)?;
                    serde_json::from_value(reply["dataset"].take()).with_context(|| {
                        format!(
                            "missing QuestDB dataset: {}",
                            response.chars().take(500).collect::<String>()
                        )
                    })?
                } else {
                    let response = self
                        .db
                        .request(&format!("{sql} FORMAT JSONCompactEachRow"), None)
                        .await?;
                    response
                        .lines()
                        .map(serde_json::from_str)
                        .collect::<Result<_, _>>()?
                };
                Ok(all
                    .into_iter()
                    .map(|row| {
                        row.into_iter()
                            .map(|v| match v {
                                Value::Null => None,
                                Value::String(s) => Some(s),
                                v => Some(v.to_string()),
                            })
                            .collect()
                    })
                    .collect())
            }
        }
    }

    pub async fn records(&mut self, relation: &str, suffix: &str) -> Result<Vec<Row>> {
        let fields = ["id", "rev", "series", "kind", "ticks", "units", "detail"];
        let ts = match self.db.engine {
            Engine::Timescale => "CAST(EXTRACT(EPOCH FROM ts)*1000000 AS BIGINT)",
            Engine::Quest => "CAST(ts AS LONG)",
            Engine::Clickhouse => "toUnixTimestamp64Micro(ts)",
        };
        let fields = [ts]
            .into_iter()
            .chain(fields)
            .enumerate()
            .map(|(index, field)| format!("{} AS f{index}", self.as_string(field)))
            .collect::<Vec<_>>()
            .join(",");
        self.strings(&format!("SELECT {fields} FROM {relation} {suffix}"))
            .await?
            .into_iter()
            .map(decode)
            .collect()
    }

    pub fn relation(&self, table: Table) -> String {
        match self.db.engine {
            Engine::Clickhouse => format!("{} FINAL", table.name()),
            _ => table.name().into(),
        }
    }

    pub fn time(&self, ts: i64) -> String {
        match self.db.engine {
            Engine::Timescale => format!("TIMESTAMPTZ '{}'", iso(ts)),
            Engine::Quest => format!("CAST({ts} AS TIMESTAMP)"),
            Engine::Clickhouse => format!("fromUnixTimestamp64Micro({ts},'UTC')"),
        }
    }

    pub fn as_string(&self, value: &str) -> String {
        match self.db.engine {
            Engine::Timescale => format!("CAST({value} AS TEXT)"),
            Engine::Quest => format!("CAST({value} AS VARCHAR)"),
            Engine::Clickhouse => format!("toString({value})"),
        }
    }
}

fn decode(v: Vec<Option<String>>) -> Result<Row> {
    let [ts, id, rev, series, kind, ticks, units, detail]: [_; 8] = v
        .try_into()
        .map_err(|_| anyhow::anyhow!("unexpected row width"))?;
    let number =
        |value: Option<String>| -> Result<i64> { Ok(value.context("missing key")?.parse()?) };
    Ok(Row {
        ts: number(ts)?,
        id: number(id)?,
        rev: number(rev)?,
        series: number(series)?,
        kind: number(kind)?,
        ticks,
        units,
        detail: detail.context("missing detail")?,
    })
}

fn tsv(rows: &[Row]) -> String {
    let mut output = String::new();
    for row in rows {
        writeln!(
            output,
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            iso(row.ts),
            row.id,
            row.rev,
            row.series,
            row.kind,
            row.ticks.as_deref().unwrap_or(r"\N"),
            row.units.as_deref().unwrap_or(r"\N"),
            row.detail.replace('\\', r"\\")
        )
        .expect("string");
    }
    output
}

fn decimal(value: Option<&str>) -> String {
    match value {
        Some(value) => format!("{value}m"),
        None => "NULL".to_owned(),
    }
}

fn line_protocol(table: &str, rows: &[Row]) -> Result<String> {
    let mut body = String::with_capacity(rows.len() * 768);
    for row in rows {
        let detail = serde_json::to_string(&row.detail)?;
        write!(
            body,
            "{table} id={}i,rev={}i,series={}i,kind={}i,detail={detail}",
            row.id, row.rev, row.series, row.kind
        )?;
        for (key, field) in [("ticks", &row.ticks), ("units", &row.units)] {
            if let Some(value) = field {
                write!(body, ",{key}=\"{value}\"")?;
            }
        }
        writeln!(
            body,
            " {}",
            row.ts.checked_mul(1000).context("timestamp overflow")?
        )?;
    }
    Ok(body)
}

fn row_binary(rows: &[Row]) -> Result<Vec<u8>> {
    let mut body = Vec::with_capacity(rows.len() * 768);
    for row in rows {
        for value in [row.ts, row.id, row.rev, row.series, row.kind] {
            body.extend(value.to_le_bytes());
        }
        for (field, width) in [(&row.ticks, 16), (&row.units, 32)] {
            match field {
                None => body.push(1),
                Some(value) => {
                    let value = value.parse::<i128>()?;
                    body.push(0);
                    body.extend(value.to_le_bytes());
                    body.resize(body.len() + width - 16, if value < 0 { 255 } else { 0 });
                }
            }
        }
        let mut length = row.detail.len();
        while length >= 128 {
            body.push((length as u8 & 127) | 128);
            length >>= 7;
        }
        body.push(length as u8);
        body.extend(row.detail.as_bytes());
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bulk_encoders_preserve_signed_coefficients_and_nulls() -> Result<()> {
        let mut row = crate::model::source(1);
        row.ticks = None;
        let bytes = row_binary(&[row.clone()])?;
        assert_eq!(&bytes[40..42], &[1, 0]);
        assert_eq!(&bytes[42..58], &i128::MIN.to_le_bytes());
        assert_eq!(&bytes[58..74], &[255; 16]);
        let line = line_protocol("history_observations", &[row])?;
        assert!(!line.contains(",ticks="));
        assert!(line.contains(&format!(",units=\"{}\"", i128::MIN)));
        Ok(())
    }
}
