//! Writing one transit day (plan 8, "Writing a day"): the files, then the manifest, then, in
//! one transaction, the day's lines deleted and `written_through` moved. A day whose manifest
//! exists is never put again: the manifest is put with `PutMode::Create` (contract 5).
use crate::GlError;
use crate::files::{self, MANIFEST};
use crate::held::Held;
use crate::rules::Rules;
use crate::store;
use bytes::Bytes;
use jiff::civil::Date;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use tokio_postgres::Client;

/// Whether `transit`'s `day` has its manifest.
pub async fn is_written(
    objects: &dyn ObjectStore,
    transit: i32,
    day: Date,
) -> Result<bool, GlError> {
    let path = Path::from(format!("{}/{MANIFEST}", files::prefix(transit, day)));
    match objects.head(&path).await {
        Ok(_) => Ok(true),
        Err(object_store::Error::NotFound { .. }) => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// Write `transit`'s `day`. A line whose account or rule is missing is `NoRule`: nothing of the
/// day is put, its lines stay.
pub async fn day(
    client: &mut Client,
    objects: &dyn ObjectStore,
    rules: &Rules,
    held: &mut Held,
    transit: i32,
    day: Date,
) -> Result<(), GlError> {
    if !is_written(objects, transit, day).await? {
        let lines = store::lines(client, transit, day).await?;
        let mut mapped = Vec::with_capacity(lines.len());
        for l in lines {
            let product = held
                .get(l.account_id)
                .and_then(|p| p.product.clone())
                .ok_or_else(|| GlError::NoRule {
                    product: format!("(account {} not held)", l.account_id),
                    posting_type: l.posting_type.clone(),
                    booking_date: Some(l.booking_date),
                })?;
            let e = rules.entry(&product, &l)?;
            mapped.push((l, e));
        }
        let built = files::build(
            transit,
            day,
            &mapped,
            &held.counts(transit, day),
            rules.sha256(),
        )?;
        let prefix = files::prefix(transit, day);
        for (name, bytes) in built.objects() {
            let path = Path::from(format!("{prefix}/{name}"));
            if name == MANIFEST {
                match put_manifest(objects, &path, bytes).await? {
                    Manifest::Put => metrics::counter!("hptp_gl_manifests_total").increment(1),
                    Manifest::Same => {
                        tracing::info!(transit, %day, "manifest already put, the same bytes")
                    }
                    Manifest::Different => tracing::error!(
                        transit, %day,
                        "manifest already put with different bytes; the day keeps the first"
                    ),
                }
            } else {
                objects
                    .put(&path, PutPayload::from_bytes(bytes.clone()))
                    .await?;
            }
        }
    }
    store::written(client, transit, day).await?;
    held.set_written(transit, day);
    tracing::info!(transit, %day, "day written");
    Ok(())
}

/// What putting a manifest found.
#[derive(Debug, PartialEq, Eq)]
pub enum Manifest {
    Put,
    /// Another writer put it first, with the same bytes.
    Same,
    /// Another writer put it first, with different bytes; theirs stays.
    Different,
}

/// Put `bytes` at `path` only if nothing is there; if something is, compare it.
pub async fn put_manifest(
    objects: &dyn ObjectStore,
    path: &Path,
    bytes: &Bytes,
) -> Result<Manifest, GlError> {
    let opts = PutOptions::from(PutMode::Create);
    match objects
        .put_opts(path, PutPayload::from_bytes(bytes.clone()), opts)
        .await
    {
        Ok(_) => Ok(Manifest::Put),
        Err(object_store::Error::AlreadyExists { .. }) => {
            let there = objects.get(path).await?.bytes().await?;
            Ok(if there == *bytes {
                Manifest::Same
            } else {
                Manifest::Different
            })
        }
        Err(e) => Err(e.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    /// Contract 5: the manifest is put only if absent. A second put is refused and counted as
    /// written; the first bytes stay.
    #[tokio::test]
    async fn a_second_manifest_put_is_refused_and_the_first_stays() {
        let objects = InMemory::new();
        let path = Path::from("gl/dt=2027-01-04/transit=1/_manifest.json");
        let first = Bytes::from_static(b"{\"a\":1}");
        assert_eq!(
            put_manifest(&objects, &path, &first).await.unwrap(),
            Manifest::Put
        );
        assert_eq!(
            put_manifest(&objects, &path, &first).await.unwrap(),
            Manifest::Same
        );
        let other = Bytes::from_static(b"{\"a\":2}");
        assert_eq!(
            put_manifest(&objects, &path, &other).await.unwrap(),
            Manifest::Different
        );
        let kept = objects.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(kept, first);
    }
}
