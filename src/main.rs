mod cli;
mod config;
mod engine;
mod metrics;
mod protocols;
mod ui;

use clap::Parser;
use cli::{Cli, Command};

#[tokio::main]
async fn main() {
    let result = match Cli::parse().command {
        Command::Init { preset } => config::init(preset),
        Command::Check(options) => match config::Config::from_options(options, true) {
            Ok(c) => engine::check(c).await,
            Err(e) => Err(e),
        },
        Command::Run(options) => match config::Config::from_options(options, false) {
            Ok(c) => engine::run(c).await,
            Err(e) => Err(e),
        },
    };
    if let Err(error) = result {
        eprintln!("error: {error:#}");
        std::process::exit(1);
    }
}
