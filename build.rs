fn main() {
    for directory in [
        "migrations",
        "asset-migrations",
        "execution-migrations",
        "history-migrations",
        "eod-migrations",
        "portfolio-migrations",
        "scope-migrations",
    ] {
        println!("cargo:rerun-if-changed={directory}");
    }
}
