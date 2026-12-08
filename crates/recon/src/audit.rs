//! The daily archive audit (Task 7): plan 6's `archiver::audit::check` over the events that
//! arrived on a day, written once to `reports/dt=D/audit.json`, each finding an alert.
//!
//! The rows of the day before are read too, so a version whose previous version arrived the
//! day before is still linked and a gap across midnight is found. A finding is reported on the
//! day the row that shows it arrived. A gap after an account was quiet for more than a day is
//! not seen here (the first version an audit reads of an account is not a gap); reconciliation's
//! own chain check and the ledger comparison of each reported day are the backstop.
use crate::error::ReconError;
use crate::store::Store;
use archiver::audit::Finding;
use archiver::event::Row;
use futures::TryStreamExt;
use jiff::civil::Date;
use jiff::{SignedDuration, Timestamp};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use serde_json::{Value, json};
use std::collections::BTreeSet;

fn err(e: impl std::fmt::Display) -> ReconError {
    ReconError::Store(e.to_string())
}

/// The arrival days to audit at `now`: those after `audited` (or from `first_day`) whose UTC
/// day ended at least `grace` ago, so the archiver has written their last batch.
pub fn due(
    audited: Option<Date>,
    first_day: Date,
    now: Timestamp,
    grace: SignedDuration,
) -> Vec<Date> {
    let mut d = audited.and_then(|a| a.tomorrow().ok()).unwrap_or(first_day);
    let mut out = Vec::new();
    loop {
        let Ok(next) = d.tomorrow() else { break };
        let Ok(end) =
            jiff::tz::TimeZone::UTC.to_timestamp(next.to_datetime(jiff::civil::Time::midnight()))
        else {
            break;
        };
        if end.checked_add(grace).is_ok_and(|t| t <= now) {
            out.push(d);
            d = next;
        } else {
            break;
        }
    }
    out
}

/// Every row archived under `events/dt=D/`.
async fn rows(archive: &dyn ObjectStore, day: Date) -> Result<Vec<Row>, ReconError> {
    let prefix = Path::from(format!("{}/dt={day}", archiver::file::PREFIX));
    let metas: Vec<_> = archive
        .list(Some(&prefix))
        .try_collect()
        .await
        .map_err(err)?;
    let mut out = Vec::new();
    for m in metas {
        let bytes = archive
            .get(&m.location)
            .await
            .map_err(err)?
            .bytes()
            .await
            .map_err(err)?;
        out.extend(archiver::file::read(&bytes).map_err(err)?);
    }
    Ok(out)
}

/// A finding as JSON, and the (account, version) of the row that shows it.
fn describe(f: &Finding) -> (Value, (i64, i64)) {
    match f {
        Finding::Rewritten {
            account_id,
            version,
            hashes,
        } => (
            json!({"kind": "rewritten", "account_id": account_id, "version": version, "hashes": hashes}),
            (*account_id, *version),
        ),
        Finding::Gap {
            account_id,
            after,
            next,
        } => (
            json!({"kind": "gap", "account_id": account_id, "after": after, "next": next}),
            (*account_id, *next),
        ),
        Finding::BrokenLink {
            account_id,
            version,
        } => (
            json!({"kind": "broken_link", "account_id": account_id, "version": version}),
            (*account_id, *version),
        ),
    }
}

/// Audit the events that arrived on `day`, write `reports/dt=D/audit.json` once, and return
/// its findings.
pub async fn day(
    archive: &dyn ObjectStore,
    store: &Store,
    day: Date,
) -> Result<Vec<Value>, ReconError> {
    let mut all = match day.yesterday() {
        Ok(before) => rows(archive, before).await?,
        Err(_) => Vec::new(),
    };
    let today = rows(archive, day).await?;
    let arrived: BTreeSet<(i64, i64)> = today.iter().map(|r| (r.account_id, r.version)).collect();
    all.extend(today);
    let findings: Vec<Value> = archiver::audit::check(&all)
        .iter()
        .map(describe)
        .filter(|(_, at)| arrived.contains(at))
        .map(|(v, _)| v)
        .collect();
    for f in &findings {
        tracing::error!(%day, "the archive shows {f}");
    }
    let text =
        serde_json::to_string_pretty(&json!({"day": day, "findings": findings})).map_err(err)?;
    store
        .write_once(&[(format!("reports/dt={day}/audit.json"), text)])
        .await?;
    Ok(findings)
}
