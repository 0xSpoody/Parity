use std::{fs::File, io::Write, path::Path};

use parity_db::investment::{
    audit::{Profile, audit},
    fixture::dry_run,
};
use serde_json::json;
use zip::{ZipWriter, write::SimpleFileOptions};

const NAV: &str = "Scheme Code;ISIN Div Payout/ ISIN Growth;ISIN Div Reinvestment;Scheme Name;Plan;Option;Net Asset Value;Date";
const SCHEMES: &str = "AMC,Code,Scheme Name,Scheme Type,Scheme Category,ISIN Div Payout/ ISIN GrowthISIN Div Reinvestment";

#[test]
fn native_delimiters_keep_both_isins_and_report_unresolved_rows() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("NAVAll.txt");
    let row = "000123;XS0000000009;XS0000000025;Synthetic;Direct;IDCW;3.1250;12-Nov-2026";
    std::fs::write(&file,format!("\u{feff}{NAV}\nOpen Ended Schemes\nSynthetic AMC\n{row}\n{row}\n123;;;Unresolved;;;0;12-Nov-2026\n124;XS0000000000;;Invalid;;;NaN;123\n125;wrong-width\n")).unwrap();
    let result = audit(Profile::AmfiNav, &file).unwrap();
    assert_eq!(result.format, "utf8-bom-delimited");
    assert_eq!(
        (
            result.rows,
            result.duplicate_rows,
            result.invalid_rows,
            result.distinct_isins
        ),
        (5, 1, 2, 2)
    );
    assert_eq!(result.findings["no-checksummed-isin"].count, 2);
    assert_eq!(result.findings["reported-zero-nav"].count, 1);
    assert_eq!(result.findings["invalid-isin"].count, 1);
    assert_eq!(result.field_missing["Plan"], 2);
    let file = dir.path().join("SchemeData.csv");
    std::fs::write(
        &file,
        format!("{SCHEMES}\nAMC,012,Synthetic \"A\" option,Open,Equity,XS0000000009XS0000000025\n"),
    )
    .unwrap();
    let result = audit(Profile::AmfiSchemes, &file).unwrap();
    assert_eq!(result.valid_isin_values, 2);
    assert_eq!(result.findings["paired-isin-observation"].count, 1);
    for bytes in [
        b"not,an,authorized,header".as_slice(),
        b"\xff\xfea\x00b\x00".as_slice(),
    ] {
        std::fs::write(&file, bytes).unwrap();
        assert!(audit(Profile::AmfiSchemes, &file).is_err());
    }
    std::fs::write(&file, format!("{SCHEMES}\n\"unclosed,field")).unwrap();
    assert!(audit(Profile::AmfiSchemes, &file).is_err());
}

#[test]
fn supplementary_listings_remain_distinct_observations() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("fixture.csv");
    std::fs::write(
        &file,
        "SYMBOL,SERIES,MARKET LOT,DATE OF LISTING\nSYNTH,W1,1,01-Jan-2026,XS0000000009\n",
    )
    .unwrap();
    let warrant = audit(Profile::NseWarrant, &file).unwrap();
    assert_eq!(warrant.distinct_isins, 1);
    assert!(audit(Profile::NseIdr, &file).is_err());
    std::fs::write(&file, "SYMBOL,SERIES,MARKET LOT,DATE OF LISTING,ISIN NUMBER\nSYNTH,DR,1,01-Jan-2026,XS0000000025\n* synthetic receipt footnote,,,,\n").unwrap();
    let receipt = audit(Profile::NseIdr, &file).unwrap();
    assert_eq!(receipt.distinct_isins, 1);
    assert_eq!(receipt.findings["source-footnote"].count, 1);
}

fn workbook(file: &Path, sheet: &str, extra_entries: usize) {
    let mut archive = ZipWriter::new(File::create(file).unwrap());
    let options = SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);
    for (name, xml) in [
        (
            "_rels/.rels",
            r#"<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Target="xl/workbook.xml" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument"/></Relationships>"#,
        ),
        (
            "[Content_Types].xml",
            r#"<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/></Types>"#,
        ),
        (
            "xl/workbook.xml",
            r#"<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="Synthetic" sheetId="1" r:id="rId1"/></sheets></workbook>"#,
        ),
        (
            "xl/_rels/workbook.xml.rels",
            r#"<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Target="worksheets/sheet1.xml" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet"/></Relationships>"#,
        ),
        (
            "xl/styles.xml",
            r#"<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><cellXfs count="2"><xf numFmtId="0"/><xf numFmtId="14"/></cellXfs></styleSheet>"#,
        ),
        ("xl/worksheets/sheet1.xml", sheet),
    ] {
        archive.start_file(name, options).unwrap();
        archive.write_all(xml.as_bytes()).unwrap();
    }
    for n in 0..extra_entries {
        archive
            .start_file(format!("synthetic-{n}"), options)
            .unwrap();
    }
    archive.finish().unwrap();
}

#[test]
fn workbook_dates_formulas_numeric_identifiers_and_archive_limits() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("fixture.xlsx");
    let sheet = r#"<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><dimension ref="A1:E1048576"/><sheetData>
        <row r="1"><c r="A1" t="inlineStr"><is><t>ISIN</t></is></c><c r="B1" t="inlineStr"><is><t>Tranche</t></is></c>
        <c r="C1" t="inlineStr"><is><t>Issue Date</t></is></c><c r="D1" t="inlineStr"><is><t>Issue price/unit</t></is></c>
        <c r="E1" t="inlineStr"><is><t>Units outstanding (in grams)</t></is></c></row>
        <row r="2"><c r="A2" t="inlineStr"><is><t>XS0000000009</t></is></c><c r="C2" s="1"><v>46023</v></c><c r="D2"><f>1+2</f><v>3</v></c></row>
        <row r="3"><c r="A3"><v>123456789</v></c><c r="C3" t="inlineStr"><is><t>2026-01-01</t></is></c></row>
        <row r="1048576"><c r="A1048576" s="1"/></row>
        </sheetData></worksheet>"#;
    workbook(&file, sheet, 0);
    let report = audit(Profile::NseSgb, &file).unwrap();
    assert_eq!(
        (report.rows, report.distinct_isins, report.invalid_rows),
        (2, 1, 1)
    );
    assert_eq!(report.findings["formula-cell"].count, 1);
    assert_eq!(report.findings["numeric-identifier-cell"].count, 1);
    assert!(!report.field_missing.contains_key("Issue Date"));
    workbook(&file, sheet, 125);
    assert!(
        audit(Profile::NseSgb, &file)
            .unwrap_err()
            .to_string()
            .contains("too many")
    );
    std::fs::write(&file, b"PK\x03\x04incomplete").unwrap();
    assert!(audit(Profile::NseSgb, &file).is_err());
}

#[test]
fn normalized_fixture_rejects_excess_precision_invalid_subtypes_and_unverified_keys() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("fixture.json");
    let fixture = json!({"fixture":true,"format":"investment-fixture-v1","revision":"first","effective_at":"2026-08-01T00:00:00Z",
    "securities":[{"issuer":"synthetic","key":"test","isin":"XS0000000009","name":"Synthetic",
    "product":{"kind":"fixed_income","class":"tbill","currency":"XTS","terms":{
        "maturity_kind":"dated","maturity_date":"2027-01-01","coupon_kind":"zero","face_value":"1.000000000000000001"
    }}}]});
    std::fs::write(&file, fixture.to_string()).unwrap();
    assert_eq!(dry_run(&file).unwrap().records, 1);
    for value in [
        "0",
        "-1",
        "NaN",
        "Infinity",
        "1e2",
        "1.0000000000000000001",
        "100000000000000000000",
        "1.1.1",
    ] {
        let mut invalid = fixture.clone();
        invalid["securities"][0]["product"]["terms"]["face_value"] = json!(value);
        std::fs::write(&file, invalid.to_string()).unwrap();
        assert!(dry_run(&file).is_err(), "{value}");
    }
    for (field, value) in [
        ("maturity_date", json!(null)),
        ("coupon_kind", json!("unknown")),
    ] {
        let mut invalid = fixture.clone();
        invalid["securities"][0]["product"]["terms"][field] = value;
        std::fs::write(&file, invalid.to_string()).unwrap();
        assert!(dry_run(&file).is_err());
    }
    for product in [
        json!({"kind":"fund_unit","manager":"fixture-amc","scheme":"","plan":"direct","option":"growth","class":"a"}),
        json!({"kind":"trust_unit","trust_kind":"etf"}),
        json!({"kind":"sgb"}),
        json!({"kind":"warrant"}),
        json!({"kind":"idr"}),
    ] {
        let mut invalid = fixture.clone();
        invalid["securities"][0]["product"] = product;
        std::fs::write(&file, invalid.to_string()).unwrap();
        assert!(dry_run(&file).is_err());
    }
}
