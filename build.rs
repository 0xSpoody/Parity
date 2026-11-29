fn main() {
    for directory in [
        "migrations",
        "asset-migrations",
        "execution-migrations",
        "history-migrations",
        "identity-migrations",
        "portfolio-migrations",
    ] {
        println!("cargo:rerun-if-changed={directory}");
    }
}
