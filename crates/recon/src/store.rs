//! Recon's objects in S3: written once, and listed.
use crate::error::ReconError;
use crate::objects::Object;
use futures::TryStreamExt;
use jiff::civil::Date;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use std::collections::BTreeSet;
use std::sync::Arc;

pub const REPORTS: &str = "reports";

#[derive(Clone)]
pub struct Store {
    os: Arc<dyn ObjectStore>,
}

fn store_err(e: impl std::fmt::Display) -> ReconError {
    ReconError::Store(e.to_string())
}

impl Store {
    pub fn new(os: Arc<dyn ObjectStore>) -> Store {
        Store { os }
    }

    /// Write each object only if none is there (`If-None-Match: *`). One already there with the
    /// same bytes is a replay after a crash; with other bytes it is an alert, and it is left as
    /// it is. Returns the paths whose stored bytes differ.
    pub async fn write_once(
        &self,
        objects: &[(String, String)],
    ) -> Result<Vec<String>, ReconError> {
        let mut differ = Vec::new();
        for (path, text) in objects {
            let location = Path::from(path.as_str());
            let opts = PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            };
            match self
                .os
                .put_opts(&location, PutPayload::from(text.clone().into_bytes()), opts)
                .await
            {
                Ok(_) => count_put(path),
                Err(object_store::Error::AlreadyExists { .. }) => {
                    let stored = self
                        .os
                        .get(&location)
                        .await
                        .map_err(store_err)?
                        .bytes()
                        .await
                        .map_err(store_err)?;
                    if stored.as_ref() != text.as_bytes() {
                        tracing::error!(path, "already written with other bytes: left as it is");
                        differ.push(path.clone());
                    }
                }
                Err(e) => return Err(store_err(e)),
            }
        }
        Ok(differ)
    }

    /// The recon-by-query objects under `reports/`, as (transit, day, object): all of them, or
    /// with `start_after`, those of that day and later. `audit.json` and any other key are left
    /// out.
    pub async fn listing(
        &self,
        start_after: Option<Date>,
    ) -> Result<BTreeSet<(i32, Date, Object)>, ReconError> {
        let prefix = Path::from(REPORTS);
        let metas: Vec<_> = match start_after {
            None => self.os.list(Some(&prefix)).try_collect().await,
            // every key of day D sorts after `reports/dt=D`, and every key of an earlier day
            // before it
            Some(d) => {
                let offset = Path::from(format!("{REPORTS}/dt={d}"));
                self.os
                    .list_with_offset(Some(&prefix), &offset)
                    .try_collect()
                    .await
            }
        }
        .map_err(store_err)?;
        Ok(metas
            .iter()
            .filter_map(|m| Object::parse_path(m.location.as_ref()))
            .filter(|(_, d, _)| start_after.is_none_or(|s| *d >= s))
            .collect())
    }

    /// The last day whose `reports/dt=D/audit.json` is written.
    pub async fn last_audit(&self) -> Result<Option<Date>, ReconError> {
        let metas: Vec<_> = self
            .os
            .list(Some(&Path::from(REPORTS)))
            .try_collect()
            .await
            .map_err(store_err)?;
        Ok(metas
            .iter()
            .filter_map(|m| {
                let rest = m.location.as_ref().strip_prefix("reports/dt=")?;
                rest.strip_suffix("/audit.json")?.parse::<Date>().ok()
            })
            .max())
    }
}

/// Count a put object: a day-end report, or a check; the audit is neither.
pub(crate) fn count_put(path: &str) {
    if path.ends_with("/day-end.json") {
        metrics::counter!("hptp_recon_reports_total").increment(1);
    } else if path.contains("/checks-") {
        metrics::counter!("hptp_recon_checks_total").increment(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    fn d(s: &str) -> Date {
        s.parse().unwrap()
    }

    #[tokio::test]
    async fn the_listing_reads_the_three_objects_and_starts_at_a_day() {
        let os = Arc::new(InMemory::new());
        for key in [
            "reports/dt=2027-01-03/transit=1/day-end.json",
            "reports/dt=2027-01-04/transit=1/day-end.json",
            "reports/dt=2027-01-04/transit=1/checks-gl.json",
            "reports/dt=2027-01-04/transit=12/checks-readstore.json",
            "reports/dt=2027-01-05/transit=2/day-end.json",
            "reports/dt=2027-01-04/audit.json",
            "reports/dt=2027-01-05/audit.json",
            "reports/dt=2027-01-04/transit=1/late/9.json",
            "reports/dt=2027-01-04/transit=01/day-end.json",
            "reports/dt=2027-01-04/transit=1/other.json",
            "recon/checkpoint.json",
        ] {
            os.put(&Path::from(key), PutPayload::from("{}"))
                .await
                .unwrap();
        }
        let store = Store::new(os);
        let all = store.listing(None).await.unwrap();
        assert_eq!(
            all,
            BTreeSet::from([
                (1, d("2027-01-03"), Object::DayEnd),
                (1, d("2027-01-04"), Object::DayEnd),
                (1, d("2027-01-04"), Object::ChecksGl),
                (12, d("2027-01-04"), Object::ChecksReadstore),
                (2, d("2027-01-05"), Object::DayEnd),
            ])
        );
        let from = store.listing(Some(d("2027-01-04"))).await.unwrap();
        assert_eq!(
            from,
            all.iter()
                .filter(|(_, day, _)| *day >= d("2027-01-04"))
                .copied()
                .collect()
        );
        assert_eq!(from.len(), 4);
        assert!(
            store
                .listing(Some(d("2027-01-06")))
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(store.last_audit().await.unwrap(), Some(d("2027-01-05")));
        let empty = Store::new(Arc::new(InMemory::new()));
        assert_eq!(empty.last_audit().await.unwrap(), None);
        assert!(empty.listing(None).await.unwrap().is_empty());
    }
}
