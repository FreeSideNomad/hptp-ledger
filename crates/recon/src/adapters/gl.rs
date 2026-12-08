//! The GL's closed days (contract 5): `gl/dt=D/transit=T/_manifest.json`, put last and once,
//! and the files it describes. Each file's length and SHA-256 are checked against the manifest
//! before use; a mismatch is a finding, not a retry.
use crate::check::{Source, SourceDay};
use crate::error::ReconError;
use arrow_array::cast::AsArray;
use arrow_array::types::Decimal128Type;
use arrow_array::{Array, RecordBatch};
use bytes::Bytes;
use futures::future::BoxFuture;
use jiff::civil::Date;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::sync::Arc;

pub const DETAILS: &str = "details.parquet";
pub const FILES: [&str; 3] = [DETAILS, "accounts.parquet", "totals.parquet"];
/// `details.parquet`'s money scale: `Decimal128(38, 10)`.
const SCALE: u32 = 10;

#[derive(Debug, Deserialize)]
struct File {
    bytes: u64,
    sha256: String,
    rows: u64,
}

/// The manifest's fields reconciliation reads; every one is required.
#[derive(Debug, Deserialize)]
struct Manifest {
    booking_date: Date,
    transit_id: i32,
    accounts: Vec<i64>,
    accounts_failed: Vec<i64>,
    lines: u64,
    files: BTreeMap<String, File>,
}

fn store_err(e: impl std::fmt::Display) -> ReconError {
    ReconError::Store(format!("GL: {e}"))
}

/// The GL's bucket (`GL_BUCKET`).
pub struct GlSource {
    objects: Arc<dyn ObjectStore>,
}

impl GlSource {
    pub fn new(objects: Arc<dyn ObjectStore>) -> GlSource {
        GlSource { objects }
    }

    async fn get(&self, path: &Path) -> Result<Option<Bytes>, ReconError> {
        match self.objects.get(path).await {
            Ok(g) => Ok(Some(g.bytes().await.map_err(store_err)?)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(store_err(e)),
        }
    }

    async fn read(&self, transit: i32, day: Date) -> Result<Option<SourceDay>, ReconError> {
        let prefix = format!("gl/dt={day}/transit={transit}");
        let Some(m) = self
            .get(&Path::from(format!("{prefix}/_manifest.json")))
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
        let mut details = None;
        for name in FILES {
            let Some(f) = m.files.get(name) else {
                return Err(ReconError::Malformed(format!(
                    "GL manifest {prefix}: no {name}"
                )));
            };
            let bytes = self.get(&Path::from(format!("{prefix}/{name}"))).await?;
            match bytes {
                Some(b) if b.len() as u64 == f.bytes && ledger::events::hash(&b) == f.sha256 => {
                    if name == DETAILS {
                        details = Some(b);
                    }
                }
                _ => {
                    tracing::error!(transit, %day, file = name, "a GL file does not match its manifest");
                    damaged.push(name.to_string());
                }
            }
        }
        let mut totals = BTreeMap::new();
        if let Some(b) = details.filter(|_| damaged.is_empty()) {
            let rows = sum(b, &mut totals)?;
            if rows != m.lines || rows != m.files[DETAILS].rows {
                return Err(ReconError::Malformed(format!(
                    "GL {prefix}: {rows} detail rows, the manifest says {}",
                    m.lines
                )));
            }
        }
        Ok(Some(SourceDay {
            accounts: m.accounts.into_iter().collect(),
            failed: m.accounts_failed.into_iter().collect(),
            totals,
            posting_types: None,
            damaged,
        }))
    }
}

/// Count and sum `details.parquet`'s rows per (`posting_type`, `adjustment`); the row count.
fn sum(
    bytes: Bytes,
    totals: &mut BTreeMap<(String, bool), (u64, Decimal)>,
) -> Result<u64, ReconError> {
    let bad = |e: &dyn std::fmt::Display| ReconError::Malformed(format!("GL details: {e}"));
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).map_err(|e| bad(&e))?;
    let names = ["posting_type", "adjustment", "amount"];
    let mask = ProjectionMask::columns(builder.parquet_schema(), names);
    let reader = builder.with_projection(mask).build().map_err(|e| bad(&e))?;
    let mut rows = 0;
    for batch in reader {
        let batch: RecordBatch = batch.map_err(|e| bad(&e))?;
        let column = |name: &str| {
            batch
                .column_by_name(name)
                .ok_or_else(|| bad(&format!("no column {name}")))
        };
        let types = column("posting_type")?
            .as_string_opt::<i32>()
            .ok_or_else(|| bad(&"posting_type is not Utf8"))?;
        let adjustments = column("adjustment")?
            .as_boolean_opt()
            .ok_or_else(|| bad(&"adjustment is not Boolean"))?;
        let amounts = column("amount")?
            .as_primitive_opt::<Decimal128Type>()
            .ok_or_else(|| bad(&"amount is not Decimal128"))?;
        if amounts.scale() != SCALE as i8 {
            return Err(bad(&format!("amount has scale {}", amounts.scale())));
        }
        for i in 0..batch.num_rows() {
            if types.is_null(i) || adjustments.is_null(i) || amounts.is_null(i) {
                return Err(bad(&format!("a null in row {i}")));
            }
            let e = totals
                .entry((types.value(i).to_string(), adjustments.value(i)))
                .or_default();
            e.0 += 1;
            e.1 += Decimal::from_i128_with_scale(amounts.value(i), SCALE);
            rows += 1;
        }
    }
    Ok(rows)
}

impl Source for GlSource {
    fn name(&self) -> &str {
        "gl"
    }

    /// `counted` is not used: the GL's day is closed once its manifest exists.
    fn day<'a>(
        &'a self,
        transit: i32,
        day: Date,
        _counted: &'a [i64],
    ) -> BoxFuture<'a, Result<Option<SourceDay>, ReconError>> {
        Box::pin(self.read(transit, day))
    }
}
