use reqwest::Url;

pub(super) fn approved(provider: &str, url: &Url) -> bool {
    if url.scheme() != "https" || url.port().is_some() || url.query().is_some() {
        return false;
    }
    match (provider, url.host_str()) {
        ("nse", Some("nsearchives.nseindia.com")) => matches!(
            url.path(),
            "/content/equities/EQUITY_L.csv"
                | "/emerge/corporates/content/SME_EQUITY_L.csv"
                | "/content/equities/eq_etfseclist.csv"
                | "/content/equities/namechange.csv"
                | "/content/equities/symbolchange.csv"
        ),
        ("upstox", Some("assets.upstox.com")) => matches!(
            url.path()
                .strip_prefix("/market-quote/instruments/exchange/"),
            Some(
                "complete.json.gz"
                    | "NSE.json.gz"
                    | "BSE.json.gz"
                    | "mf-instruments.json.gz"
                    | "suspended-instrument.json.gz"
                    | "NSE_MIS.json.gz"
                    | "BSE_MIS.json.gz"
            )
        ),
        ("amfi", Some("portal.amfiindia.com")) => url.path() == "/spages/NAVAll.txt",
        _ => false,
    }
}
