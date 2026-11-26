#[cfg(feature = "allocations")]
mod allocation;
mod bench;
mod codec;
mod distribution;
mod impair;
mod model;
mod transport;

use crate::{
    codec::Codec,
    model::{Batch, Kind, fixture},
};
use anyhow::Result;
use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Codecs {
        #[arg(long, default_value_t = 20_000)]
        iterations: usize,
    },
    Net(bench::Net),
    Fanout(distribution::Fanout),
    Fixtures {
        directory: PathBuf,
        #[arg(long)]
        verify_java: bool,
    },
}

fn interop(directory: PathBuf, verify: bool) -> Result<()> {
    std::fs::create_dir_all(&directory)?;
    let mut records = (1..=13)
        .map(|i| fixture(Kind::parse(i).unwrap(), u32::from(i), u64::from(i)))
        .collect::<Vec<_>>();
    records[0].prices[0] = 0;
    records[1].prices[1] = -901;
    let batch = Batch {
        catalog: 801,
        session: 121,
        sequence: 987,
        records,
    };
    for (codec, name) in [
        (Codec::Proto, "proto"),
        (Codec::Sbe, "sbe"),
        (Codec::Fixed, "fixed"),
    ] {
        if verify {
            if matches!(codec, Codec::Fixed) {
                continue;
            }
            let bytes = std::fs::read(directory.join(format!("java-{name}.bin")))?;
            anyhow::ensure!(codec.decode(&bytes)? == batch, "Java {name} values differ");
            println!("Java {name} -> Rust: all 13 typed records verified");
        } else {
            std::fs::write(
                directory.join(format!("rust-{name}.bin")),
                codec.encode(&batch)?,
            )?;
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Codecs { iterations } => bench::codec_bench(iterations),
        Command::Net(args) => bench::network(args).await,
        Command::Fanout(args) => distribution::measure(args),
        Command::Fixtures {
            directory,
            verify_java,
        } => interop(directory, verify_java),
    }
}
