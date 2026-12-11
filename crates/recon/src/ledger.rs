//! Recon by query's reads of the ledger (plan 9b, "Reads"; spec "The queries, and what they
//! cost"). Connected to the primary as the `ledger_repair` role, which may only select from
//! `account` and `ledger_entry`, with `statement_timeout = 30s`. Every read of `ledger_entry` is
//! an index probe per account. Dates are passed as text and cast, as `ledger::repair` does.
use crate::error::ReconError;
use crate::shapes::{LedgerAccount, SummaryRow};
use jiff::civil::Date;
use rust_decimal::Decimal;
use std::collections::BTreeMap;
use std::path::Path;
use tokio_postgres::{Client, IsolationLevel, Transaction};
use transaction_rules::AccountType;

/// The `application_name` of recon's reading connection.
pub const APPLICATION_NAME: &str = "hptp-recon-read";

/// The day summary of a chunk's accounts: `$1` the ids, `$2` the day.
pub const SUMMARY_SQL: &str = "SELECT e.account_id, e.txn_type, e.adjustment, e.value_date::text,
        (e.amount < 0) AS negative, count(*), sum(e.amount)
 FROM ledger_entry e
 WHERE e.account_id = ANY($1::bigint[]) AND e.booking_date = $2::text::date
 GROUP BY 1, 2, 3, 4, 5
 ORDER BY 1, 2, 3, 4, 5";

/// The postings booked after each account's X: `$1` the ids, `$2` each one's X, as text.
pub const LATER_SQL: &str = "SELECT e.account_id, e.booking_date::text, e.txn_type, sum(e.amount)
 FROM unnest($1::bigint[], $2::text[]::date[]) AS x(id, as_of)
 JOIN ledger_entry e ON e.account_id = x.id AND e.booking_date > x.as_of
 GROUP BY 1, 2, 3
 ORDER BY 1, 2, 3";

/// One account of a chunk: (id, product, product version, `opened_on`, `open_day`).
pub type ChunkAccount = (i64, String, i32, Date, Date);

/// One chunk of a transit's accounts, and their postings booked on the day, read in one
/// snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LedgerChunk {
    /// In id order.
    pub accounts: Vec<ChunkAccount>,
    /// In (account, posting type number, adjustment, value date, sign) order.
    pub summary: Vec<SummaryRow>,
}

/// The products recon runs, by (name, version): an account's `txn_type` is named by its own
/// product and version.
#[derive(Debug, Clone, Default)]
pub struct Products {
    by_version: BTreeMap<(String, i32), AccountType>,
}

impl Products {
    pub fn new(products: impl IntoIterator<Item = AccountType>) -> Products {
        Products {
            by_version: products
                .into_iter()
                .map(|p| ((p.name.clone(), p.version as i32), p))
                .collect(),
        }
    }

    /// The products of `PRODUCT_PATHS`, comma-separated, loaded as the ledger loads them.
    pub fn from_paths(paths: &str) -> Result<Products, ReconError> {
        let mut products = Vec::new();
        for p in paths.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let loaded = ::ledger::product::load(Path::new(p))
                .map_err(|e| ReconError::Config(format!("PRODUCT_PATHS {p}: {e}")))?;
            products.push(loaded.product().clone());
        }
        if products.is_empty() {
            return Err(ReconError::Config("PRODUCT_PATHS names no product".into()));
        }
        Ok(Products::new(products))
    }

    /// Every product, by (name, version).
    pub fn all(&self) -> impl Iterator<Item = &AccountType> {
        self.by_version.values()
    }

    /// Product `name` version `version`, or `UnknownProduct`.
    pub fn get(&self, name: &str, version: i32) -> Result<&AccountType, ReconError> {
        self.by_version
            .get(&(name.to_string(), version))
            .ok_or_else(|| ReconError::UnknownProduct(format!("{name} v{version}")))
    }

    /// Product `name` version `version`, if account `id`'s `engine_state.shape` is that
    /// product's [`AccountType::shape_hash`], as `ledger::repair::read_account` requires: the
    /// same name and version with transaction types or positions in another order would name
    /// the account's types wrongly. Otherwise `UnknownProduct`.
    pub fn checked(
        &self,
        id: i64,
        name: &str,
        version: i32,
        shape: Option<&serde_json::Value>,
    ) -> Result<&AccountType, ReconError> {
        let p = self.get(name, version)?;
        let stored = shape.and_then(serde_json::Value::as_u64);
        if stored != Some(p.shape_hash()) {
            return Err(ReconError::UnknownProduct(format!(
                "account {id} is stored with another shape than {name} v{version} ({stored:?})"
            )));
        }
        Ok(p)
    }

    /// The posting type numbered `txn_type` in product `name` version `version`.
    pub fn type_name(&self, name: &str, version: i32, txn_type: i16) -> Result<String, ReconError> {
        let p = self.get(name, version)?;
        u16::try_from(txn_type)
            .ok()
            .and_then(|t| p.transaction_type_name(t))
            .map(str::to_string)
            .ok_or_else(|| {
                ReconError::UnknownPostingType(format!("{txn_type} of {name} v{version}"))
            })
    }
}

fn pg(e: tokio_postgres::Error) -> ReconError {
    ReconError::Ledger(e.to_string())
}

fn date(s: &str) -> Result<Date, ReconError> {
    s.parse()
        .map_err(|e| ReconError::Ledger(format!("date {s:?}: {e}")))
}

fn opt_date(s: Option<String>) -> Result<Option<Date>, ReconError> {
    s.as_deref().map(date).transpose()
}

/// Recon's connection to the ledger.
pub struct LedgerReader {
    client: Client,
    products: Products,
}

impl LedgerReader {
    /// Connect to `url` (`LEDGER_READ_URL`, as `ledger_repair`) with `statement_timeout = 30s`.
    pub async fn connect(url: &str, products: Products) -> Result<LedgerReader, ReconError> {
        let mut config: tokio_postgres::Config = url.parse().map_err(pg)?;
        config.application_name(APPLICATION_NAME);
        let client = ::ledger::db::connect_with(&config).await.map_err(pg)?;
        client
            .batch_execute("SET statement_timeout = '30s'")
            .await
            .map_err(pg)?;
        Ok(LedgerReader { client, products })
    }

    /// The connection, for diagnostics and tests.
    pub fn client(&mut self) -> &mut Client {
        &mut self.client
    }

    pub fn products(&self) -> &Products {
        &self.products
    }

    async fn snapshot(&mut self) -> Result<Transaction<'_>, ReconError> {
        self.client
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await
            .map_err(pg)
    }

    /// The transits with accounts, ascending: a skip scan of `account_transit_open_day`, one
    /// index probe per transit.
    pub async fn transits(&self) -> Result<Vec<i32>, ReconError> {
        let rows = self
            .client
            .query(
                "WITH RECURSIVE t(id) AS (
                   (SELECT transit_id FROM account ORDER BY transit_id LIMIT 1)
                   UNION ALL
                   SELECT (SELECT a.transit_id FROM account a WHERE a.transit_id > t.id
                           ORDER BY a.transit_id LIMIT 1)
                   FROM t WHERE t.id IS NOT NULL
                 )
                 SELECT id FROM t WHERE id IS NOT NULL",
                &[],
            )
            .await
            .map_err(pg)?;
        Ok(rows.iter().map(|r| r.get(0)).collect())
    }

    /// The day before the transit's lowest `open_day`; `None` for a transit with no accounts.
    pub async fn closed_through(&self, transit: i32) -> Result<Option<Date>, ReconError> {
        let r = self
            .client
            .query_one(
                "SELECT (min(open_day) - 1)::text FROM account WHERE transit_id = $1",
                &[&transit],
            )
            .await
            .map_err(pg)?;
        opt_date(r.get(0))
    }

    /// Whether some account of the transit has `open_day` after `day`.
    pub async fn ended(&self, transit: i32, day: Date) -> Result<bool, ReconError> {
        let r = self
            .client
            .query_one(
                "SELECT coalesce(max(open_day) > $2::text::date, false)
                 FROM account WHERE transit_id = $1",
                &[&transit, &day.to_string()],
            )
            .await
            .map_err(pg)?;
        Ok(r.get(0))
    }

    /// The accounts counted on `day` that have not finished its day-end, ascending.
    pub async fn held(&self, transit: i32, day: Date) -> Result<Vec<i64>, ReconError> {
        let rows = self
            .client
            .query(
                "SELECT id FROM account
                 WHERE transit_id = $1 AND opened_on <= $2::text::date
                   AND open_day <= $2::text::date
                 ORDER BY id",
                &[&transit, &day.to_string()],
            )
            .await
            .map_err(pg)?;
        Ok(rows.iter().map(|r| r.get(0)).collect())
    }

    /// The transit's first `opened_on`; `None` for a transit with no accounts. No index.
    pub async fn first_opened(&self, transit: i32) -> Result<Option<Date>, ReconError> {
        let r = self
            .client
            .query_one(
                "SELECT min(opened_on)::text FROM account WHERE transit_id = $1",
                &[&transit],
            )
            .await
            .map_err(pg)?;
        opt_date(r.get(0))
    }

    /// Up to `limit` accounts of the transit with id after `after`, and their postings booked
    /// on `day`, summarised, in one `REPEATABLE READ READ ONLY` transaction. An account of a
    /// product or version not in [`Products`], or a posting type its product does not have, is
    /// an error.
    pub async fn chunk(
        &mut self,
        transit: i32,
        after: i64,
        limit: i64,
        day: Date,
    ) -> Result<LedgerChunk, ReconError> {
        let tx = self.snapshot().await?;
        let rows = tx
            .query(
                "SELECT id, product, product_version, opened_on::text, open_day::text,
                        engine_state->'shape'
                 FROM account WHERE transit_id = $1 AND id > $2 ORDER BY id LIMIT $3",
                &[&transit, &after, &limit],
            )
            .await
            .map_err(pg)?;
        let ids: Vec<i64> = rows.iter().map(|r| r.get(0)).collect();
        let summary = tx
            .query(SUMMARY_SQL, &[&ids, &day.to_string()])
            .await
            .map_err(pg)?;
        tx.commit().await.map_err(pg)?;

        let mut accounts = Vec::with_capacity(rows.len());
        let mut products: BTreeMap<i64, (String, i32)> = BTreeMap::new();
        for r in &rows {
            let (id, product, version): (i64, String, i32) = (r.get(0), r.get(1), r.get(2));
            // an account of a product recon does not run, or stored with another shape, stops
            // the transit's work, postings or not
            let shape: Option<serde_json::Value> = r.get(5);
            self.products
                .checked(id, &product, version, shape.as_ref())?;
            products.insert(id, (product.clone(), version));
            accounts.push((id, product, version, date(r.get(3))?, date(r.get(4))?));
        }
        let summary = summary
            .iter()
            .map(|r| {
                let account_id: i64 = r.get(0);
                let (product, version) = &products[&account_id];
                let count: i64 = r.get(5);
                Ok(SummaryRow {
                    account_id,
                    product: product.clone(),
                    product_version: *version,
                    posting_type: self.products.type_name(product, *version, r.get(1))?,
                    adjustment: r.get(2),
                    value_date: date(r.get(3))?,
                    negative: r.get(4),
                    count: u64::try_from(count)
                        .map_err(|_| ReconError::Ledger(format!("count {count}")))?,
                    sum: r.get(6),
                })
            })
            .collect::<Result<Vec<_>, ReconError>>()?;
        Ok(LedgerChunk { accounts, summary })
    }

    /// The accounts of `ids_with_x`, each with its current `open_day` and positions and its
    /// postings booked after its own X, which it keeps as its `as_of`, in one `REPEATABLE READ
    /// READ ONLY` transaction. An id the ledger does not have is left out; an id asked twice is
    /// an error. In id order.
    pub async fn positions(
        &mut self,
        ids_with_x: &[(i64, Date)],
    ) -> Result<Vec<LedgerAccount>, ReconError> {
        let ids: Vec<i64> = ids_with_x.iter().map(|(id, _)| *id).collect();
        let xs: Vec<String> = ids_with_x.iter().map(|(_, x)| x.to_string()).collect();
        let asked: BTreeMap<i64, Date> = ids_with_x.iter().copied().collect();
        if asked.len() != ids_with_x.len() {
            return Err(ReconError::Ledger(
                "positions: an account is asked for twice".into(),
            ));
        }
        let tx = self.snapshot().await?;
        let accounts = tx
            .query(
                "SELECT id, product, product_version, open_day::text, engine_state->'positions',
                        engine_state->'shape'
                 FROM account WHERE id = ANY($1::bigint[]) ORDER BY id",
                &[&ids],
            )
            .await
            .map_err(pg)?;
        let later = tx.query(LATER_SQL, &[&ids, &xs]).await.map_err(pg)?;
        tx.commit().await.map_err(pg)?;

        let mut out: BTreeMap<i64, LedgerAccount> = BTreeMap::new();
        for r in &accounts {
            let (id, product, version): (i64, String, i32) = (r.get(0), r.get(1), r.get(2));
            let shape: Option<serde_json::Value> = r.get(5);
            let p = self
                .products
                .checked(id, &product, version, shape.as_ref())?;
            let positions: Vec<Decimal> = serde_json::from_value(r.get(4))
                .map_err(|e| ReconError::Ledger(format!("account {id}: positions: {e}")))?;
            if positions.len() != p.positions.len() {
                return Err(ReconError::Ledger(format!(
                    "account {id} has {} positions, {product} v{version} has {}",
                    positions.len(),
                    p.positions.len()
                )));
            }
            out.insert(
                id,
                LedgerAccount {
                    id,
                    product,
                    product_version: version,
                    open_day: date(r.get(3))?,
                    positions,
                    as_of: asked[&id],
                    later: Vec::new(),
                },
            );
        }
        for r in &later {
            let id: i64 = r.get(0);
            let Some(a) = out.get_mut(&id) else {
                continue;
            };
            let name = self
                .products
                .type_name(&a.product, a.product_version, r.get(2))?;
            a.later.push((date(r.get(1))?, name, r.get(3)));
        }
        Ok(out.into_values().collect())
    }

    /// The accounts among `ids` the ledger has, with their `opened_on`, in id order.
    pub async fn exists(&self, ids: &[i64]) -> Result<Vec<(i64, Date)>, ReconError> {
        let rows = self
            .client
            .query(
                "SELECT id, opened_on::text FROM account WHERE id = ANY($1::bigint[]) ORDER BY id",
                &[&ids],
            )
            .await
            .map_err(pg)?;
        rows.iter()
            .map(|r| Ok((r.get(0), date(r.get(1))?)))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(v: u32) -> String {
        format!(
            "{}/../../products/everyday_savings.v{v}.json",
            env!("CARGO_MANIFEST_DIR")
        )
    }

    #[test]
    fn products_load_from_product_paths_and_name_types_by_version() {
        let p = Products::from_paths(&format!(" {} ,{},", path(1), path(2))).unwrap();
        assert_eq!(p.all().count(), 2);
        assert_eq!(p.type_name("everyday_savings", 2, 6).unwrap(), "fee");
        assert_eq!(
            p.type_name("everyday_savings", 1, 7).unwrap(),
            "track_breach"
        );
        assert_eq!(p.type_name("everyday_savings", 2, 7).unwrap(), "lower_min");
        assert!(matches!(
            p.type_name("everyday_savings", 3, 0),
            Err(ReconError::UnknownProduct(_))
        ));
        assert!(matches!(
            p.type_name("other", 2, 0),
            Err(ReconError::UnknownProduct(_))
        ));
        for t in [9, -1] {
            assert!(matches!(
                p.type_name("everyday_savings", 2, t),
                Err(ReconError::UnknownPostingType(_))
            ));
        }
    }

    #[test]
    fn an_account_stored_with_another_shape_is_refused() {
        let p = Products::from_paths(&path(2)).unwrap();
        let shape = p.get("everyday_savings", 2).unwrap().shape_hash();
        let ok = serde_json::json!(shape);
        assert!(p.checked(1, "everyday_savings", 2, Some(&ok)).is_ok());
        let other = serde_json::json!(shape ^ 1);
        for stored in [Some(&other), None, Some(&serde_json::Value::Null)] {
            assert!(matches!(
                p.checked(1, "everyday_savings", 2, stored),
                Err(ReconError::UnknownProduct(m)) if m.contains("account 1") && m.contains("shape")
            ));
        }
        assert!(matches!(
            p.checked(1, "everyday_savings", 3, Some(&ok)),
            Err(ReconError::UnknownProduct(_))
        ));
    }

    #[test]
    fn product_paths_that_name_nothing_or_a_missing_file_are_refused() {
        for paths in ["", " , "] {
            assert!(matches!(
                Products::from_paths(paths),
                Err(ReconError::Config(m)) if m.contains("PRODUCT_PATHS")
            ));
        }
        assert!(matches!(
            Products::from_paths("/no/such/product.json"),
            Err(ReconError::Config(m)) if m.contains("/no/such/product.json")
        ));
    }
}
