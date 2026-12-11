//! `hptp-load`: runs a profile and prints its snapshots (`run`), serves the control API
//! (`serve`), or checks the deployed stack's Kafka settings (`preflight`). `run` and `serve` go
//! through one `RunControl`: one run at a time, on a fresh stack.
//!
//! ```text
//! hptp-load run <profile.toml> [--seed N] [--workers N] [--worker-containers N] [--accounts N]
//!                              [--commands-per-day N] [--runs DIR]
//! hptp-load serve [--stack local|deployed] [--addr 127.0.0.1:8090] [--ui-origin URL]
//!                 [--profiles DIR] [--runs DIR] [--allow-remote] [--ui-dir DIR]
//! hptp-load preflight [--brokers HOST:PORT,...]
//! ```
//!
//! `run` runs a profile on its own stack: `Local` (testcontainers) or the deployed stack
//! (`deploy/stack`, started with `make up`). `serve` serves one stack, `local` unless
//! `--stack` says otherwise. `serve` listens on a loopback address only, unless
//! `--allow-remote` is given: the API has no authentication.
//!
//! With `--ui-dir` (or `HPTP_UI_DIR`; the image sets `/app/ui`) `serve` also serves the web UI
//! built from `ui/` on the same address, with the API under `/harness` too and `/prom/*`
//! proxied to Prometheus at `PROM_URL` (default `http://127.0.0.1:9090`), which is also where
//! `GET /stack` asks whether metrics are on; and, for the account pages, `/ledger/*` proxied
//! to the ledger's query API at `LEDGER_URL` (default `http://127.0.0.1:8082`) and
//! `/ledger-commands/*` to its command API at `LEDGER_COMMANDS_URL` (default
//! `http://127.0.0.1:8080`).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use harness::api::{self, Access};
use harness::control::{
    Backend, LocalBackend, Overrides, PROMETHEUS_URL, RunControl, RunState, deployed_backend,
};
use harness::measure::Snapshot;
use harness::observe::TOPIC;
use harness::preflight;
use harness::profile::{Profile, StackKind};
use harness::stack::Stack;
use harness::stack::deployed::Deployed;

const USAGE: &str = "usage:
  hptp-load run <profile.toml> [--seed N] [--workers N] [--worker-containers N] [--accounts N] [--commands-per-day N] [--runs DIR]
  hptp-load serve [--stack local|deployed] [--addr 127.0.0.1:8090] [--ui-origin URL] [--profiles DIR] [--runs DIR] [--allow-remote] [--ui-dir DIR]
  hptp-load preflight [--brokers HOST:PORT,...]";

struct Args {
    positional: Vec<String>,
    flags: Vec<(String, String)>,
    /// Flags without a value.
    switches: Vec<String>,
}

/// The flags that take no value.
const SWITCHES: [&str; 1] = ["allow-remote"];

impl Args {
    fn parse(args: impl Iterator<Item = String>) -> Result<Args, String> {
        let mut positional = Vec::new();
        let mut flags = Vec::new();
        let mut switches = Vec::new();
        let mut it = args.peekable();
        while let Some(a) = it.next() {
            if let Some(name) = a.strip_prefix("--").filter(|n| SWITCHES.contains(n)) {
                switches.push(name.to_string());
            } else if let Some(name) = a.strip_prefix("--") {
                let v = it.next().ok_or_else(|| format!("--{name} needs a value"))?;
                flags.push((name.to_string(), v));
            } else {
                positional.push(a);
            }
        }
        Ok(Args {
            positional,
            flags,
            switches,
        })
    }

    fn switch(&mut self, name: &str) -> bool {
        let had = self.switches.iter().any(|s| s == name);
        self.switches.retain(|s| s != name);
        had
    }

    fn take(&mut self, name: &str) -> Option<String> {
        let i = self.flags.iter().position(|(n, _)| n == name)?;
        Some(self.flags.remove(i).1)
    }

    fn number<T: std::str::FromStr>(&mut self, name: &str) -> Result<Option<T>, String> {
        self.take(name)
            .map(|v| {
                v.parse()
                    .map_err(|_| format!("--{name}: {v} is not a number"))
            })
            .transpose()
    }

    fn done(&self) -> Result<(), String> {
        match (self.flags.first(), self.switches.first()) {
            (Some((n, _)), _) | (None, Some(n)) => Err(format!("unknown option --{n}")),
            (None, None) => Ok(()),
        }
    }
}

fn default_profiles() -> PathBuf {
    harness::stack::profiles_dir()
}

fn line(state: RunState, s: &Snapshot) -> String {
    let last = |v: &[(i64, u64)]| v.last().map_or(0, |(_, n)| *n);
    let opt = |v: Option<i64>| v.map_or("-".to_string(), |n| n.to_string());
    format!(
        "{} {:?} {} | decided/s {} published/s {} | answered p99 {:.1} ms publish p99 {:.1} ms | \
         queue {} partitions open {} | lag rs {} gl {} ar {} | findings {} ({} expected, {} unexpected)",
        s.day.map_or("-".to_string(), |d| d.to_string()),
        state,
        s.phase
            .map_or("-".to_string(), |p| format!("{p:?}").to_lowercase()),
        last(&s.throughput.decided_per_s),
        last(&s.throughput.published_per_s),
        s.latency_ms.answered.p99,
        s.latency_ms.publish.p99,
        opt(s.queue.depth),
        opt(s.queue.partitions_open),
        opt(s.lag.readstore),
        opt(s.lag.gl),
        opt(s.lag.archiver),
        s.findings.expected + s.findings.unexpected,
        s.findings.expected,
        s.findings.unexpected,
    )
}

async fn run(mut args: Args) -> Result<ExitCode, String> {
    let [path] = args.positional.as_slice() else {
        return Err(USAGE.into());
    };
    let profile = Profile::load(path).map_err(|e| format!("{path}: {e}"))?;
    let seed = args.number("seed")?;
    let overrides = Overrides {
        workers: args.number("workers")?,
        worker_containers: args.number("worker-containers")?,
        accounts: args.number("accounts")?,
        commands_per_day: args.number("commands-per-day")?,
        shape: None,
        ..Overrides::default()
    };
    let runs = PathBuf::from(args.take("runs").unwrap_or_else(|| "runs".into()));
    args.done()?;
    let backend: Arc<dyn Backend> = match profile.stack {
        StackKind::Local => Arc::new(LocalBackend),
        StackKind::Deployed => Arc::new(deployed_backend()?),
    };
    let control = RunControl::new(backend, default_profiles(), runs.clone());
    let run = control
        .start_profile(profile, seed, overrides)
        .await
        .map_err(|e| e.to_string())?;
    let id = run.id();
    println!("run {id}: writing {}", runs.join(&id).display());
    let r = run.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            eprintln!("stopping after the current step");
            r.stop();
        }
    });
    while !run.state().ended() {
        tokio::time::sleep(Duration::from_secs(1)).await;
        println!("{}", line(run.state(), &run.snapshot()));
    }
    let status = run.status();
    let results = run.results().unwrap_or_default();
    println!(
        "run {id}: {:?}; criteria {}; headline {}",
        status.state,
        serde_json::to_string(&status.criteria).unwrap_or_default(),
        results["headline"]
    );
    if let Some(e) = results["error"].as_str() {
        println!("run {id}: error: {e}");
    }
    println!("results: {}", runs.join(&id).join("results.json").display());
    Ok(if status.state == RunState::Passed {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

async fn serve(mut args: Args) -> Result<ExitCode, String> {
    if !args.positional.is_empty() {
        return Err(USAGE.into());
    }
    let addr: SocketAddr = args
        .take("addr")
        .unwrap_or_else(|| "127.0.0.1:8090".into())
        .parse()
        .map_err(|e| format!("--addr: {e}"))?;
    let allow_remote = args.switch("allow-remote");
    if !addr.ip().is_loopback() {
        if !allow_remote {
            return Err(format!(
                "--addr {addr} is not a loopback address: the API has no authentication; give \
                 --allow-remote to serve it anyway"
            ));
        }
        eprintln!(
            "hptp-load: WARNING: serving the control API on {addr}, which is not loopback; it \
             has no authentication"
        );
    }
    let ui_origin = args.take("ui-origin");
    let backend: Arc<dyn Backend> = match args.take("stack").as_deref() {
        None | Some("local") => Arc::new(LocalBackend),
        Some("deployed") => Arc::new(deployed_backend()?),
        Some(other) => return Err(format!("--stack {other}: local or deployed")),
    };
    let profiles = args
        .take("profiles")
        .map_or_else(default_profiles, PathBuf::from);
    let runs = PathBuf::from(args.take("runs").unwrap_or_else(|| "runs".into()));
    let ui_dir = args
        .take("ui-dir")
        .or_else(|| std::env::var("HPTP_UI_DIR").ok().filter(|d| !d.is_empty()))
        .map(PathBuf::from);
    args.done()?;
    if let Some(d) = &ui_dir
        && !d.join("index.html").is_file()
    {
        return Err(format!(
            "--ui-dir {}: no index.html there (build the UI: cd ui && bun run build)",
            d.display()
        ));
    }
    // the UI's /prom and the API's metrics status ask the same Prometheus
    let prom_url = std::env::var("PROM_URL")
        .or_else(|_| std::env::var("PROMETHEUS_URL"))
        .unwrap_or_else(|_| PROMETHEUS_URL.into());
    let control = RunControl::new(backend, profiles, runs).with_prometheus(prom_url.clone());
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| format!("{addr}: {e}"))?;
    let port = listener.local_addr().map_err(|e| e.to_string())?.port();
    // the account pages: the ledger's query API and its command API
    let ledger_url = std::env::var("LEDGER_URL").unwrap_or_else(|_| api::LEDGER_URL.into());
    let ledger_commands_url =
        std::env::var("LEDGER_COMMANDS_URL").unwrap_or_else(|_| api::LEDGER_COMMANDS_URL.into());
    let ui = ui_dir.map(|dir| api::Ui {
        dir,
        prom_url,
        ledger_url,
        ledger_commands_url,
    });
    let serves_ui = ui.is_some();
    let app = api::app(control, Access { port, ui_origin }, ui);
    // the Host check admits only 127.0.0.1 and localhost on this port: on 0.0.0.0 (in the
    // stack's container, published on the same port) that is the address that works
    let ip = if addr.ip().is_unspecified() {
        std::net::Ipv4Addr::LOCALHOST.into()
    } else {
        addr.ip()
    };
    let shown = SocketAddr::new(ip, port);
    println!("hptp-load: the control API on http://{shown}");
    if serves_ui {
        println!("hptp-load: the UI on http://{shown}/");
    }
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .map_err(|e| e.to_string())?;
    Ok(ExitCode::SUCCESS)
}

/// Preflight's two parts against the deployed stack's brokers (or `--brokers`): exit 1 on a
/// difference. A missing `events` is not one: it is checked at a run's first event.
async fn preflight(mut args: Args) -> Result<ExitCode, String> {
    if !args.positional.is_empty() {
        return Err(USAGE.into());
    }
    let brokers = match args.take("brokers") {
        Some(b) => b,
        None => Deployed::open()?.brokers(),
    };
    args.done()?;
    let mut report = preflight::brokers(&brokers).await?;
    report.extend(preflight::topic(&brokers, TOPIC).await?);
    print!("{report}");
    // the deployed stack has three brokers: a check not covered is a difference
    let differences = report.differences_strict();
    if differences.is_empty() {
        println!("preflight: no difference");
        Ok(ExitCode::SUCCESS)
    } else {
        println!("preflight: {} difference(s)", differences.len());
        Ok(ExitCode::FAILURE)
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_writer(std::io::stderr)
        .init();
    let mut all = std::env::args().skip(1);
    let command = all.next();
    let args = match Args::parse(all) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let r = match command.as_deref() {
        Some("run") => run(args).await,
        Some("serve") => serve(args).await,
        Some("preflight") => preflight(args).await,
        _ => Err(USAGE.into()),
    };
    r.unwrap_or_else(|e| {
        eprintln!("hptp-load: {e}");
        ExitCode::from(2)
    })
}
