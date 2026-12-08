use crate::cli::{Options, Preset, Protocol, RateMode};
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, time::Duration};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub target: Option<String>,
    pub protocol: Option<Protocol>,
    pub headers: Vec<String>,
    pub query: Vec<String>,
    pub users: Option<usize>,
    pub rate: Option<f64>,
    pub rate_mode: Option<RateMode>,
    pub duration: Option<String>,
    pub ramp_up: Option<String>,
    pub burst_at: Option<String>,
    pub burst_multiplier: Option<f64>,
    pub jitter: Option<u64>,
    pub churn: Option<f64>,
    pub method: Option<String>,
    pub event: Option<String>,
    pub body: Option<String>,
    pub wait_ack: bool,
    pub binary: bool,
    pub timeout: Option<u64>,
    pub namespace: Option<String>,
    pub auth: Option<String>,
    pub join: Vec<String>,
    pub tui: bool,
    pub no_color: bool,
    pub log_dir: Option<PathBuf>,
    pub csv: Option<PathBuf>,
    pub fail_on_error_rate: Option<f64>,
}

pub fn seconds(value: &str) -> Result<Duration> {
    let value = value.trim();
    let (number, factor) = if let Some(s) = value.strip_suffix("ms") {
        (s, 0.001)
    } else if let Some(s) = value.strip_suffix('s') {
        (s, 1.0)
    } else if let Some(s) = value.strip_suffix('m') {
        (s, 60.0)
    } else if let Some(s) = value.strip_suffix('h') {
        (s, 3600.0)
    } else {
        (value, 1.0)
    };
    let n: f64 = number.parse().context("invalid duration")?;
    let seconds = n * factor;
    if !seconds.is_finite() || !(0.0..=31_536_000.0).contains(&seconds) {
        bail!("duration must be between zero and one year");
    }
    Ok(Duration::from_secs_f64(seconds))
}

impl Config {
    pub fn from_options(o: Options, check: bool) -> Result<Self> {
        let mut c: Self = if let Some(path) = &o.config {
            let contents = std::fs::read_to_string(path)
                .with_context(|| format!("reading {}", path.display()))?;
            if matches!(
                path.extension().and_then(|s| s.to_str()),
                Some("yaml" | "yml")
            ) {
                serde_yaml::from_str(&contents).context("invalid YAML config")?
            } else {
                serde_json::from_str(&contents).context("invalid JSON config")?
            }
        } else {
            Self::default()
        };
        macro_rules! override_value { ($($field:ident),*) => { $(if o.$field.is_some() { c.$field = o.$field; })* }; }
        c.target = o.target.or(o.url).or(c.target);
        override_value!(
            protocol,
            users,
            rate,
            rate_mode,
            duration,
            ramp_up,
            burst_at,
            burst_multiplier,
            jitter,
            churn,
            method,
            event,
            body,
            timeout,
            namespace,
            auth,
            log_dir,
            csv,
            fail_on_error_rate
        );
        if !o.header.is_empty() {
            c.headers = o.header;
        }
        if !o.query.is_empty() {
            c.query = o.query;
        }
        if !o.join.is_empty() {
            c.join = o.join;
        }
        c.wait_ack |= o.wait_ack;
        c.binary |= o.binary;
        c.tui |= o.tui;
        c.no_color |= o.no_color || std::env::var_os("NO_COLOR").is_some();
        if check {
            c.users = Some(1);
            c.tui = false;
        }
        let target = c.target.as_ref().context("target URL is required")?;
        let url = url::Url::parse(target).context("invalid target URL")?;
        c.protocol = Some(c.protocol.unwrap_or(match url.scheme() {
            "http" | "https" => Protocol::Http,
            "ws" | "wss" => Protocol::Ws,
            _ => bail!("unsupported URL scheme"),
        }));
        let valid_scheme = match c.protocol.unwrap() {
            Protocol::Http => matches!(url.scheme(), "http" | "https"),
            Protocol::Ws => matches!(url.scheme(), "ws" | "wss"),
            Protocol::Socketio => matches!(url.scheme(), "http" | "https" | "ws" | "wss"),
        };
        if !valid_scheme || url.host_str().is_none() {
            bail!("URL scheme does not match protocol or host is missing");
        }
        if c.protocol != Some(Protocol::Ws) && c.binary {
            bail!("--binary is only supported for WebSocket targets");
        }
        if c.protocol == Some(Protocol::Http) && c.churn.unwrap_or(0.0) > 0.0 {
            bail!("--churn is only supported for WebSocket and Socket.IO targets");
        }
        if c.protocol != Some(Protocol::Socketio)
            && (c.namespace.is_some() || c.auth.is_some() || !c.join.is_empty())
        {
            bail!("namespace, auth and join steps require Socket.IO");
        }
        if c.users.unwrap_or(100) == 0 {
            bail!("users must be greater than zero");
        }
        if !c.rate.unwrap_or(1.0).is_finite()
            || !(0.000001..=1_000_000.0).contains(&c.rate.unwrap_or(1.0))
        {
            bail!("rate must be between 0.000001 and 1000000");
        }
        if c.timeout.unwrap_or(5000) == 0 {
            bail!("timeout must be greater than zero");
        }
        if c.jitter.unwrap_or(0) > 86_400_000 {
            bail!("jitter must not exceed one day");
        }
        if let Some(method) = &c.method {
            method
                .parse::<reqwest::Method>()
                .context("invalid HTTP method")?;
        }
        if let Some(namespace) = &c.namespace {
            if !namespace.starts_with('/') {
                bail!("namespace must start with /");
            }
        }
        for value in [&c.duration, &c.ramp_up, &c.burst_at].into_iter().flatten() {
            seconds(value)?;
        }
        if seconds(c.duration.as_deref().unwrap_or("60s"))?.is_zero() {
            bail!("duration must be greater than zero");
        }
        if let Some(n) = c.burst_multiplier {
            if !n.is_finite() || !(1.0..=1_000_000.0).contains(&n) {
                bail!("burst multiplier must be between 1 and 1000000");
            }
        }
        for (name, value) in [
            ("churn", c.churn),
            ("fail-on-error-rate", c.fail_on_error_rate),
        ] {
            if let Some(n) = value {
                if !n.is_finite() || !(0.0..=100.0).contains(&n) {
                    bail!("{name} must be between 0 and 100");
                }
            }
        }
        for header in &c.headers {
            let (name, value) = header
                .split_once(':')
                .context("headers must be KEY:VALUE")?;
            reqwest::header::HeaderName::from_bytes(name.trim().as_bytes())
                .context("invalid header name")?;
            reqwest::header::HeaderValue::from_str(value.trim()).context("invalid header value")?;
        }
        for query in &c.query {
            if query.split_once('=').is_none() {
                bail!("query parameters must be KEY=VALUE");
            }
        }
        for join in &c.join {
            if !matches!(join.split_once('='), Some((event, _)) if !event.is_empty()) {
                bail!("join steps must be EVENT=JSON");
            }
        }
        if let Some(auth) = &c.auth {
            serde_json::from_str::<serde_json::Value>(auth).context("auth must be JSON")?;
        }
        if let Some(body) = &c.body {
            if let Some(path) = body.strip_prefix('@') {
                c.body = Some(
                    std::fs::read_to_string(path)
                        .with_context(|| format!("reading body file {path}"))?,
                );
            }
        }
        Ok(c)
    }
}

pub fn init(preset: Preset) -> Result<()> {
    let (target, protocol, event, body, query) = match preset {
        Preset::Http => ("http://localhost:3000/", Protocol::Http, None, None, vec![]),
        Preset::Ws => (
            "ws://localhost:3000/",
            Protocol::Ws,
            None,
            Some("hello from {{vu_id}}".into()),
            vec![],
        ),
        Preset::Socketio => (
            "http://localhost:3000",
            Protocol::Socketio,
            Some("message".into()),
            Some(r#"{"vu":{{vu_id}},"seq":{{seq}}}"#.into()),
            vec![],
        ),
        Preset::Sails => (
            "http://localhost:1337",
            Protocol::Socketio,
            Some("get".into()),
            Some(r#"{"url":"/","data":{"vu":{{vu_id}}}}"#.into()),
            vec!["__sails_io_sdk_version=1.2.1".into()],
        ),
    };
    let c = Config {
        target: Some(target.into()),
        protocol: Some(protocol),
        users: Some(100),
        rate: Some(1.0),
        duration: Some("60s".into()),
        event,
        body,
        query,
        ..Config::default()
    };
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open("stampede.config.json")
        .context("creating stampede.config.json (file must not already exist)")?;
    writeln!(file, "{}", serde_json::to_string_pretty(&c)?)?;
    println!("Created stampede.config.json");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::{Cli, Command};
    use clap::Parser;

    #[test]
    fn durations_and_validation() {
        assert_eq!(seconds("1.5m").unwrap(), Duration::from_secs(90));
        assert_eq!(seconds("25ms").unwrap(), Duration::from_millis(25));
        assert!(seconds("-1s").is_err());
        assert!(seconds("NaN").is_err());
        let Command::Run(options) =
            Cli::try_parse_from(["stampede", "run", "http://localhost", "--rate", "0"])
                .unwrap()
                .command
        else {
            panic!("expected run")
        };
        assert!(Config::from_options(options, false).is_err());
    }

    #[test]
    fn yaml_config_merges_cli_overrides() {
        let path = std::env::temp_dir().join(format!("stampede-{}.yaml", uuid::Uuid::new_v4()));
        std::fs::write(
            &path,
            "target: http://localhost\nusers: 3\nrate: 2\nheaders:\n  - 'X-Old: yes'\n",
        )
        .unwrap();
        let args = [
            "stampede",
            "run",
            "--config",
            path.to_str().unwrap(),
            "--users",
            "7",
            "--header",
            "X-New: yes",
        ];
        let Command::Run(options) = Cli::try_parse_from(args).unwrap().command else {
            panic!("expected run")
        };
        let result = Config::from_options(options, false);
        std::fs::remove_file(path).unwrap();
        let config = result.unwrap();
        assert_eq!(config.users, Some(7));
        assert_eq!(config.rate, Some(2.0));
        assert_eq!(config.headers, ["X-New: yes"]);
    }
}
