use parity_db::{
    catalog,
    catalog_crosswalk::reconcile,
    input::{Format, Source},
};

use crate::support::{at, write};

#[test]
fn deterministic_authority_join_produces_a_valid_crosswalk() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let source = write(
        path,
        "equity.csv",
        include_str!("../fixtures/synthetic-nse-equity.csv"),
    );
    let issues = write(
        path,
        "issues.csv",
        concat!(
            "isin,issuer_key,legal_name,share_form,share_class,paid_status\n",
            "XS0000000025,ISSUER,Same Name,preference,B,fully_paid\n",
            "XS0000000009,ISSUER,Same Name,ordinary,A,fully_paid\n",
            "XS0000000033,SECOND,Same Name,ordinary,A,partly_paid\n",
        ),
    );
    let listing_data = [
        "XS0000000009,000ABC,EQ,line-a",
        "XS0000000025,FIXPREF,P1,pref-a",
        "XS0000000033,FIXPAID,E1,paid-a",
    ];
    let listing_header = "isin,symbol,series,line_key\n";
    let listings = write(
        path,
        "listings.csv",
        format!("{listing_header}{}\n", listing_data.join("\n")),
    );
    let reversed = write(
        path,
        "reversed.csv",
        format!(
            "{listing_header}{}\n",
            listing_data
                .into_iter()
                .rev()
                .collect::<Vec<_>>()
                .join("\n")
        ),
    );
    let first = path.join("first.csv");
    let second = path.join("second.csv");
    let format = Format::NseEquityListV1;
    let day = at(2).date_naive();
    let result = reconcile(&source, format, day, &issues, &listings, &first).unwrap();
    assert_eq!(
        (
            result.source_rows,
            result.matched_rows,
            result.unique_issues
        ),
        (3, 3, 3)
    );
    let other = reconcile(&source, format, day, &issues, &reversed, &second).unwrap();
    assert_eq!(result.crosswalk_sha256, other.crosswalk_sha256);
    assert_ne!(
        result.listing_authority_sha256,
        other.listing_authority_sha256
    );
    assert_eq!(
        std::fs::read(&first).unwrap(),
        std::fs::read(second).unwrap()
    );
    assert_eq!(
        catalog::dry_run(Source::Nse, format, "test", at(2), &source, &first)
            .unwrap()
            .candidates,
        3
    );

    let missing = write(
        path,
        "missing.csv",
        format!("{listing_header}{}\n", listing_data[0]),
    );
    let absent = path.join("absent.csv");
    let report = reconcile(&source, format, day, &issues, &missing, &absent).unwrap();
    assert_eq!(report.matched_rows, 1);
    assert_eq!(report.rejected.len(), 2);
    assert!(!absent.exists());

    let conflict = write(
        path,
        "conflict.csv",
        format!(
            "{listing_header}{}\nXS0000000009,FIXPREF,P1,conflict\n",
            listing_data.join("\n")
        ),
    );
    assert!(reconcile(&source, format, day, &issues, &conflict, &absent).is_err());
}
