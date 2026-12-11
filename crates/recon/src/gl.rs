//! Recon by query's read of the GL bucket (plan 9b, "Reads"): a closed transit day's
//! `_manifest.json`, put last and once, and its `accounts.parquet` rows. Each file the manifest
//! lists is checked against its length and SHA-256, as the GL adapter did; a file that does not
//! match is listed as damaged, not retried.
use crate::error::ReconError;
use crate::shapes::GlDay;
use ::gl::files::{ACCOUNTS, DETAILS, MANIFEST, SCALE, TOTALS};
use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal128Type, Int64Type};
use arrow_array::{Array, RecordBatch};
use bytes::Bytes;
use jiff::civil::Date;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::sync::Arc;

/// The files of a day, as the GL writes them.
pub const FILES: [&str; 3] = [DETAILS, ACCOUNTS, TOTALS];

#[derive(Debug, Deserialize)]
struct File {
    bytes: u64,
    sha256: String,
    rows: u64,
}

/// The manifest's fields recon reads; every one is required.
#[derive(Debug, Deserialize)]
struct Manifest {
    booking_date: Date,
    transit_id: i32,
    rules: String,
    accounts: Vec<i64>,
    files: BTreeMap<String, File>,
}

fn store_err(e: impl std::fmt::Display) -> ReconError {
    ReconError::Store(format!("GL: {e}"))
}

/// The GL's bucket (`GL_BUCKET`).
pub struct GlReader {
    objects: Arc<dyn ObjectStore>,
}

impl GlReader {
    pub fn new(objects: Arc<dyn ObjectStore>) -> GlReader {
        GlReader { objects }
    }

    async fn get(&self, path: &Path) -> Result<Option<Bytes>, ReconError> {
        match self.objects.get(path).await {
            Ok(g) => Ok(Some(g.bytes().await.map_err(store_err)?)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(store_err(e)),
        }
    }

    /// Transit `transit`'s day `day`, or `None` while its manifest is absent.
    pub async fn day(&self, transit: i32, day: Date) -> Result<Option<GlDay>, ReconError> {
        let prefix = ::gl::files::prefix(transit, day);
        let Some(m) = self
            .get(&Path::from(format!("{prefix}/{MANIFEST}")))
            .await?
        else {
            return Ok(None);
        };
        let m: Manifest = serde_json::from_slice(&m)
            .map_err(|e| ReconError::Malformed(format!("GL manifest {prefix}: {e}")))?;
        if (m.booking_date, m.transit_id) != (day, transit) {
            return Err(ReconError::Malformed(format!(
                "GL manifest {prefix} is for transit {} on {}",
                m.transit_id, m.booking_date
            )));
        }
        let mut damaged = Vec::new();
        let mut accounts = None;
        for name in FILES {
            let Some(f) = m.files.get(name) else {
                return Err(ReconError::Malformed(format!(
                    "GL manifest {prefix}: no {name}"
                )));
            };
            let bytes = self.get(&Path::from(format!("{prefix}/{name}"))).await?;
            match bytes {
                Some(b) if b.len() as u64 == f.bytes && ::ledger::events::hash(&b) == f.sha256 => {
                    if name == ACCOUNTS {
                        accounts = Some(b);
                    }
                }
                _ => {
                    tracing::error!(transit, %day, file = name, "a GL file does not match its manifest");
                    damaged.push(name.to_string());
                }
            }
        }
        let mut rows = BTreeMap::new();
        if let Some(b) = accounts {
            let n = read_accounts(b, &mut rows)?;
            if n != m.files[ACCOUNTS].rows {
                return Err(ReconError::Malformed(format!(
                    "GL {prefix}: {n} account rows, the manifest says {}",
                    m.files[ACCOUNTS].rows
                )));
            }
        }
        Ok(Some(GlDay {
            accounts: m.accounts,
            rules: m.rules,
            rows,
            damaged,
        }))
    }
}

/// `accounts.parquet`'s rows into `rows`, keyed by (`account_id`, `gl_account`); the row count.
fn read_accounts(
    bytes: Bytes,
    rows: &mut BTreeMap<(i64, String), (Decimal, Decimal, i64)>,
) -> Result<u64, ReconError> {
    let bad = |e: &dyn std::fmt::Display| ReconError::Malformed(format!("GL accounts: {e}"));
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .map_err(|e| bad(&e))?
        .build()
        .map_err(|e| bad(&e))?;
    let money = |v: i128| Decimal::try_from_i128_with_scale(v, SCALE as u32).map_err(|e| bad(&e));
    let mut n = 0;
    for batch in reader {
        let batch: RecordBatch = batch.map_err(|e| bad(&e))?;
        let column = |name: &str| {
            batch
                .column_by_name(name)
                .ok_or_else(|| bad(&format!("no column {name}")))
        };
        let ids = column("account_id")?
            .as_primitive_opt::<Int64Type>()
            .ok_or_else(|| bad(&"account_id is not Int64"))?;
        let gl_accounts = column("gl_account")?
            .as_string_opt::<i32>()
            .ok_or_else(|| bad(&"gl_account is not Utf8"))?;
        let mut sums = Vec::new();
        for name in ["debit", "credit"] {
            let a = column(name)?
                .as_primitive_opt::<Decimal128Type>()
                .ok_or_else(|| bad(&format!("{name} is not Decimal128")))?;
            if a.scale() != SCALE {
                return Err(bad(&format!("{name} has scale {}", a.scale())));
            }
            sums.push(a);
        }
        let legs = column("legs")?
            .as_primitive_opt::<Int64Type>()
            .ok_or_else(|| bad(&"legs is not Int64"))?;
        let (debits, credits) = (sums[0], sums[1]);
        for i in 0..batch.num_rows() {
            if ids.is_null(i)
                || gl_accounts.is_null(i)
                || debits.is_null(i)
                || credits.is_null(i)
                || legs.is_null(i)
            {
                return Err(bad(&format!("a null in row {i}")));
            }
            let key = (ids.value(i), gl_accounts.value(i).to_string());
            let value = (
                money(debits.value(i))?,
                money(credits.value(i))?,
                legs.value(i),
            );
            if rows.insert(key.clone(), value).is_some() {
                return Err(bad(&format!("two rows for {key:?}")));
            }
            n += 1;
        }
    }
    Ok(n)
}
