//! Writing one transit day (plan 8, "Writing a day"): the files, then the manifest, then, in
//! one transaction, the day's lines deleted and `written_through` moved. A day whose manifest
//! exists is never put again.
use crate::GlError;
use crate::files::{self, MANIFEST};
use crate::held::Held;
use crate::rules::Rules;
use crate::store;
use jiff::civil::Date;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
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
            objects
                .put(
                    &Path::from(format!("{prefix}/{name}")),
                    PutPayload::from_bytes(bytes.clone()),
                )
                .await?;
        }
    }
    store::written(client, transit, day).await?;
    held.set_written(transit, day);
    tracing::info!(transit, %day, "day written");
    Ok(())
}
