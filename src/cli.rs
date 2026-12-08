use clap::{Args, Parser, Subcommand, ValueEnum};

#[derive(Parser)]
#[command(version, about = "High-concurrency multi-protocol load testing")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
pub enum Command {
    Run(Options),
    Check(Options),
    Init {
        #[arg(long, value_enum, default_value = "http")]
        preset: Preset,
    },
}

#[derive(Clone, Copy, Debug, ValueEnum, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Protocol {
    Http,
    Ws,
    Socketio,
}

#[derive(Clone, Copy, Debug, ValueEnum, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum RateMode {
    PerUser,
    Global,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum Preset {
    Http,
    Ws,
    Socketio,
    Sails,
}

#[derive(Args, Debug)]
pub struct Options {
    pub url: Option<String>,
    #[arg(short = 't', long, env = "STAMPEDE_TARGET", conflicts_with = "url")]
    pub target: Option<String>,
    #[arg(short, long, value_enum, env = "STAMPEDE_PROTOCOL")]
    pub protocol: Option<Protocol>,
    #[arg(short, long, env = "STAMPEDE_CONFIG")]
    pub config: Option<std::path::PathBuf>,
    #[arg(short = 'H', long)]
    pub header: Vec<String>,
    #[arg(short, long)]
    pub query: Vec<String>,
    #[arg(short, long, env = "STAMPEDE_USERS")]
    pub users: Option<usize>,
    #[arg(short, long, env = "STAMPEDE_RATE")]
    pub rate: Option<f64>,
    #[arg(long, value_enum)]
    pub rate_mode: Option<RateMode>,
    #[arg(short, long, env = "STAMPEDE_DURATION")]
    pub duration: Option<String>,
    #[arg(long)]
    pub ramp_up: Option<String>,
    #[arg(long)]
    pub burst_at: Option<String>,
    #[arg(long)]
    pub burst_multiplier: Option<f64>,
    #[arg(long)]
    pub jitter: Option<u64>,
    #[arg(long)]
    pub churn: Option<f64>,
    #[arg(short, long)]
    pub method: Option<String>,
    #[arg(short, long)]
    pub event: Option<String>,
    #[arg(short, long)]
    pub body: Option<String>,
    #[arg(long)]
    pub wait_ack: bool,
    #[arg(long)]
    pub binary: bool,
    #[arg(long)]
    pub timeout: Option<u64>,
    #[arg(long)]
    pub namespace: Option<String>,
    #[arg(long)]
    pub auth: Option<String>,
    #[arg(long)]
    pub join: Vec<String>,
    #[arg(long)]
    pub tui: bool,
    #[arg(long)]
    pub no_color: bool,
    #[arg(short = 'o', long)]
    pub log_dir: Option<std::path::PathBuf>,
    #[arg(long)]
    pub csv: Option<std::path::PathBuf>,
    #[arg(long)]
    pub fail_on_error_rate: Option<f64>,
}
