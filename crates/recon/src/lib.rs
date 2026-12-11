//! Reconciliation. Plan 9's stream consumer (`runner` and the modules it uses), which `main`
//! still runs, and recon by query (plan 9b) beside it: a periodic job that compares each store
//! with the ledger by query and writes `day-end.json`, `checks-readstore.json` and
//! `checks-gl.json` once per transit day. Its entry points are [`run`] and [`check`]; `main`
//! switches to them in Task 6, when the stream consumer goes.
pub mod adapters;
pub mod audit;
pub mod check;
pub mod compare;
pub mod config;
pub mod error;
pub mod gl;
pub mod ledger;
pub mod lock;
pub mod objects;
pub mod pass;
pub mod posting;
pub mod profile;
pub mod reader;
pub mod readstore;
pub mod report;
pub mod rules;
pub mod runner;
pub mod shapes;
pub mod stamps;
pub mod state;
pub mod store;

use config::RunConfig;
use error::ReconError;
use jiff::civil::Date;
use pass::{DayCheck, Pass, Settings, Sources};
use store::Store;
use tokio::sync::watch;

/// The histograms' upper bounds, in seconds, for `telemetry::install`: a pass and a query.
pub const SECONDS_BUCKETS: &[f64] = &[
    0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0,
];

fn pass_of(config: &RunConfig) -> Result<Pass, ReconError> {
    Pass::new(
        Sources {
            ledger_url: config.ledger_url.clone(),
            products: config.products.clone(),
            mongodb_uri: config.mongodb_uri.clone(),
            mongodb_database: config.mongodb_database.clone(),
            gl: config.gl.clone(),
            gl_rules: config.gl_rules.clone(),
        },
        Settings {
            first_day: config.first_day,
            settle: config.settle,
            overdue: config.overdue,
            chunk: config.chunk,
        },
        Store::new(config.recon.clone()),
        config.clock.clone(),
    )
}

/// Recon by query as a process (spec "The pass"): the start checks, the single-writer lock,
/// then a pass at start and every `RECON_EVERY_SECS`, each followed by the archive audit of
/// the arrival days due. Returns `Ok` once `stop` is set (or its sender is gone); `Config` if a
/// start check refuses; `Busy` if another recon holds the lock; `LockLost` once the lock's
/// connection is gone. Any other error is confined to a transit or a pass and logged.
pub async fn run(config: RunConfig, mut stop: watch::Receiver<bool>) -> Result<(), ReconError> {
    let pass = pass_of(&config)?;
    let lock = lock::acquire(&config.ledger_url).await?;
    let mut pass = pass.with_lock(lock);
    let store = Store::new(config.recon.clone());
    let mut audited = match store.last_audit().await {
        Ok(a) => a,
        Err(e) => {
            tracing::error!("listing the audits: {e}");
            None
        }
    };
    tracing::info!(
        products = config.products.all().count(),
        first_day = %config.first_day,
        every = ?config.every,
        settle = ?config.settle,
        chunk = config.chunk,
        overdue = ?config.overdue,
        audit = config.archive.is_some(),
        "recon by query starting"
    );
    loop {
        if *stop.borrow() {
            return Ok(());
        }
        pass.check_lock().await?;
        pass.pass().await?;
        if let Some(archive) = &config.archive {
            let days = audit::due(
                audited,
                config.first_day,
                jiff::Timestamp::now(),
                config.audit_after,
            );
            for d in days {
                pass.check_lock().await?;
                match audit::day(archive.as_ref(), &store, d).await {
                    Ok(_) => audited = Some(d),
                    Err(e) => {
                        tracing::error!(day = %d, "the archive audit: {e}");
                        break;
                    }
                }
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(config.every) => {}
            changed = stop.changed() => {
                if changed.is_err() {
                    return Ok(());
                }
            }
        }
    }
}

/// `hptp-recon check --transit T --day D [--account N]`: the same comparisons for one due
/// day, or one account of it, with the findings confirmed. Read-only: no lock, no object
/// written.
pub async fn check(
    config: &RunConfig,
    transit: i32,
    day: Date,
    account: Option<i64>,
) -> Result<DayCheck, ReconError> {
    pass_of(config)?.check_day(transit, day, account).await
}
