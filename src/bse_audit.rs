//! Offline verification of the documented positional BSE cash scrip master.
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    time::Instant,
};

use anyhow::{Context, Result, ensure};
use bigdecimal::BigDecimal;
use chrono::NaiveDate;
use csv::StringRecord;
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::input::{self, Reject, valid_isin};

pub(crate) const COLUMNS: usize = 120;
pub(crate) const MAX_BYTES: u64 = 32 * 1024 * 1024;
pub(crate) const MAX_ROWS: usize = 40_000;

#[derive(Serialize)]
pub struct Report {
    pub business_date: NaiveDate,
    pub sha256: String,
    pub bytes: usize,
    pub source_rows: usize,
    pub unique_equities: usize,
    pub unique_cash_isins: usize,
    pub unique_cash_symbols: usize,
    pub cash_rows_missing_isin: usize,
    pub cash_rows_invalid_isin: usize,
    pub cash_rows_missing_symbol: usize,
    pub cash_rows_missing_scrip_code: usize,
    pub security_types: BTreeMap<String, usize>,
    pub suspended: usize,
    pub inactive: usize,
    pub non_equity_rows: usize,
    pub exact_repeats: usize,
    pub rejected: Vec<Reject>,
    pub elapsed_ms: f64,
}

#[derive(Eq, PartialEq)]
pub(crate) struct Equity {
    pub symbol: String,
    pub group: String,
    pub name: String,
    pub isin: String,
    pub market_lot: i64,
    pub face_paise: i64,
    pub tick: BigDecimal,
    pub status: Status,
}

#[derive(Eq, PartialEq)]
pub(crate) enum Status {
    Active,
    Suspended,
    Inactive,
}

pub fn audit(path: &Path, header_sha256: Option<&str>) -> Result<Report> {
    let started = Instant::now();
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .context("invalid BSE file name")?;
    let date = name
        .strip_prefix("BSE_EQ_SCRIP_")
        .and_then(|name| name.strip_suffix(".csv"))
        .filter(|date| date.len() == 8 && date.bytes().all(|byte| byte.is_ascii_digit()))
        .context("expected BSE_EQ_SCRIP_DDMMYYYY.csv")?;
    let business_date = NaiveDate::parse_from_str(date, "%d%m%Y")?;
    let mut reader = input::bse_csv(path, None, None)?;
    let mut report = Report {
        business_date,
        sha256: String::new(),
        bytes: 0,
        source_rows: 0,
        unique_equities: 0,
        unique_cash_isins: 0,
        unique_cash_symbols: 0,
        cash_rows_missing_isin: 0,
        cash_rows_invalid_isin: 0,
        cash_rows_missing_symbol: 0,
        cash_rows_missing_scrip_code: 0,
        security_types: BTreeMap::new(),
        suspended: 0,
        inactive: 0,
        non_equity_rows: 0,
        exact_repeats: 0,
        rejected: Vec::new(),
        elapsed_ms: 0.0,
    };
    let mut row = StringRecord::new();
    if let Some(expected) = header_sha256 {
        ensure!(
            reader.read_record(&mut row)? && row.len() == COLUMNS,
            "unsupported BSE header width"
        );
        ensure!(
            hex::encode(Sha256::digest(serde_json::to_vec(
                &row.iter().collect::<Vec<_>>()
            )?)) == expected,
            "BSE column labels differ from the reviewed header digest"
        );
    }
    let mut seen: BTreeMap<i64, Option<Equity>> = BTreeMap::new();
    while reader.read_record(&mut row)? {
        ensure!(row.len() == COLUMNS, "unsupported BSE record width");
        report.source_rows += 1;
        ensure!(
            report.source_rows <= MAX_ROWS,
            "BSE source exceeds row bound"
        );
        let line = row
            .position()
            .context("BSE source line unavailable")?
            .line();
        let security_type = row[7].trim();
        *report
            .security_types
            .entry(security_type.into())
            .or_default() += 1;
        let parsed = match security_type {
            "DB" | "GS" | "MF" => {
                report.non_equity_rows += 1;
                continue;
            }
            "EQ" => {
                let isin = row[4].trim();
                report.cash_rows_missing_isin += usize::from(isin.is_empty());
                report.cash_rows_invalid_isin += usize::from(!isin.is_empty() && !valid_isin(isin));
                report.cash_rows_missing_symbol += usize::from(row[1].trim().is_empty());
                report.cash_rows_missing_scrip_code += usize::from(row[0].trim().is_empty());
                equity(&row)
            }
            _ => Err("unsupported BSE security type"),
        };
        match parsed {
            Ok((code, equity)) => match seen.entry(code) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(Some(equity));
                }
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    if entry.get().as_ref() == Some(&equity) {
                        report.exact_repeats += 1;
                    } else {
                        entry.insert(None);
                        report.rejected.push(Reject::new(
                            line,
                            "conflicting-scrip-code",
                            "same BSE scrip code describes different facts",
                        ));
                    }
                }
            },
            Err(reason) => report
                .rejected
                .push(Reject::new(line, "invalid-bse-row", reason)),
        }
    }
    ensure!(report.source_rows > 0, "BSE master contains no source rows");
    let mut isins = BTreeSet::new();
    let mut symbols = BTreeSet::new();
    for equity in seen.into_values().flatten() {
        report.unique_equities += 1;
        report.suspended += usize::from(equity.status == Status::Suspended);
        report.inactive += usize::from(equity.status == Status::Inactive);
        isins.insert(equity.isin);
        symbols.insert(equity.symbol);
    }
    report.unique_cash_isins = isins.len();
    report.unique_cash_symbols = symbols.len();
    let artifact = input::artifact(reader);
    report.sha256 = hex::encode(artifact.sha256);
    report.bytes = artifact.bytes.try_into()?;
    report.elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;
    Ok(report)
}

pub(crate) fn equity(row: &StringRecord) -> Result<(i64, Equity), &'static str> {
    fn digits(value: &str) -> Option<i64> {
        if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        value.parse::<i64>().ok().filter(|value| *value > 0)
    }
    fn text(value: &str, maximum: usize) -> bool {
        (1..=maximum).contains(&value.len()) && !value.chars().any(char::is_control)
    }
    fn tick(value: &str) -> Option<BigDecimal> {
        let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
        if !(1..=3).contains(&whole.len())
            || fraction.len() > 2
            || value.ends_with('.')
            || !whole
                .bytes()
                .chain(fraction.bytes())
                .all(|b| b.is_ascii_digit())
        {
            return None;
        }
        value.parse::<BigDecimal>().ok().filter(|value| *value > 0)
    }
    let code = digits(row[0].trim()).ok_or("invalid scrip code")?;
    let symbol = row[1].trim();
    let group = row[2].trim();
    let name = row[3].trim();
    let isin = row[4].trim();
    if !text(symbol, 12) || !text(group, 3) || !text(name, 40) || !valid_isin(isin) {
        return Err("invalid BSE identity or listing label");
    }
    if row[63].trim() != "E" {
        return Err("equity row disagrees with price convention");
    }
    let market_lot = digits(row[5].trim()).ok_or("invalid market lot")?;
    let face_paise = digits(row[6].trim()).ok_or("invalid face value in paise")?;
    let price_tick = tick(row[57].trim()).ok_or("invalid exact tick size")?;
    if tick(row[8].trim()).as_ref() != Some(&price_tick) {
        return Err("tick size fields disagree");
    }
    let status = match row[59].trim() {
        "A" => Status::Active,
        "S" => Status::Suspended,
        "I" => Status::Inactive,
        _ => return Err("unknown BSE trading status"),
    };
    Ok((
        code,
        Equity {
            symbol: symbol.to_owned(),
            group: group.to_owned(),
            name: name.to_owned(),
            isin: isin.to_owned(),
            market_lot,
            face_paise,
            tick: price_tick,
            status,
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn documented_positional_cash_contract_detects_conflicts_and_unknown_formats() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("BSE_EQ_SCRIP_02122026.csv");
        let mut base = [""; COLUMNS];
        for (column, value) in [
            (1, "000601"),
            (2, "SYNTH"),
            (3, "B"),
            (4, "Synthetic Cash Ltd"),
            (5, "XS0000000009"),
            (6, "20"),
            (7, "1000"),
            (8, "EQ"),
            (9, "0.05"),
            (58, "0.05"),
            (60, "S"),
            (64, "E"),
        ] {
            base[column - 1] = value;
        }
        let mut alternate = base;
        alternate[0] = "602";
        alternate[59] = "I";
        let mut invalid = base;
        invalid[8] = "0.03";
        let mut non_equity = base;
        non_equity[7] = "MF";
        let mut conflict = alternate;
        conflict[2] = "X";
        let rows = [base, base, alternate, invalid, non_equity, conflict];
        let data = rows.map(|row| row.join(",")).join("\n");
        std::fs::write(&file, &data).unwrap();
        let report = audit(&file, None).unwrap();
        assert_eq!(
            report.business_date,
            NaiveDate::from_ymd_opt(2026, 12, 2).unwrap()
        );
        assert_eq!(
            (
                report.source_rows,
                report.unique_equities,
                report.suspended,
                report.inactive,
                report.non_equity_rows,
                report.exact_repeats
            ),
            (6, 1, 1, 0, 1, 1)
        );
        assert_eq!(
            report
                .rejected
                .iter()
                .map(|row| row.code)
                .collect::<Vec<_>>(),
            ["invalid-bse-row", "conflicting-scrip-code"]
        );
        assert_eq!(
            report.security_types,
            BTreeMap::from([("EQ".into(), 5), ("MF".into(), 1)])
        );
        assert_eq!(
            (report.unique_cash_isins, report.unique_cash_symbols),
            (1, 1)
        );
        assert_eq!(report.sha256, hex::encode(Sha256::digest(data.as_bytes())));
        assert_eq!(report.bytes, data.len());
        std::fs::write(&file, format!("{data}\nwrong,width")).unwrap();
        assert!(audit(&file, None).is_err());
        std::fs::write(&file, data).unwrap();
        assert!(audit(&file, Some("wrong-header-digest")).is_err());
    }

    #[test]
    fn audit_rejects_truncated_final_field_and_preserves_exact_header_labels() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("BSE_EQ_SCRIP_02122026.csv");
        let mut header = [""; COLUMNS];
        header[0] = " Scrip Code ";
        let digest = hex::encode(Sha256::digest(
            serde_json::to_vec(&header.as_slice()).unwrap(),
        ));
        let mut row = [""; COLUMNS];
        row[7] = "EQ";
        let data = format!("{}\r\n{}", header.join(","), row.join(","));
        std::fs::write(&file, &data).unwrap();
        let report = audit(&file, Some(&digest)).unwrap();
        assert_eq!(report.source_rows, 1);
        assert_eq!(report.cash_rows_missing_isin, 1);
        assert_eq!(report.cash_rows_missing_symbol, 1);
        assert_eq!(report.cash_rows_missing_scrip_code, 1);
        assert_eq!(report.rejected[0].code, "invalid-bse-row");
        std::fs::write(&file, format!("{data}\"truncated")).unwrap();
        let error = audit(&file, Some(&digest)).err().unwrap();
        assert!(error.to_string().contains("malformed CSV at line 2"));
    }
}
