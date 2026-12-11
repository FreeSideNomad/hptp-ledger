//! Recon by query's GL read (plan 9b, Task 4), against days written by the GL's own writer
//! (`gl::files::build`, `gl::write::put_manifest`) on a local object store, with the GL's own
//! rules file. The proof: for each `gl_check` case of Task 3, the GL's output for the same
//! postings, read back, shows no difference with the ledger's summary of them.
use gl::files::{self, ACCOUNTS, Counts, DETAILS, MANIFEST};
use gl::line::Line;
use gl::rules::{Entry, Rules};
use jiff::civil::Date;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use recon::compare::gl_check;
use recon::gl::GlReader;
use recon::shapes::{GlDay, SummaryRow};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const T: i32 = 7;
const PRODUCT: &str = "everyday_savings";

fn d(s: &str) -> Date {
    s.parse().unwrap()
}

fn day() -> Date {
    d("2027-01-04")
}

fn rules() -> Rules {
    Rules::load(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../products/gl-rules.json"),
    )
    .unwrap()
}

/// A local object store in a temporary directory, removed when the directory is dropped.
fn local() -> (tempfile::TempDir, Arc<dyn ObjectStore>) {
    let dir = tempfile::Builder::new()
        .prefix("recon-query-gl-")
        .tempdir()
        .unwrap();
    let objects = Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    (dir, objects)
}

/// One posting booked on the day: (account, sequence, value date, type, adjustment, amount).
type P = (i64, i64, &'static str, &'static str, bool, Decimal);

/// The postings as the GL maps them, with its own rules.
fn lines(postings: &[P], rules: &Rules) -> Vec<(Line, Entry)> {
    postings
        .iter()
        .map(
            |(account_id, sequence, value_date, t, adjustment, amount)| {
                let l = Line {
                    account_id: *account_id,
                    transit_id: T,
                    sequence: *sequence,
                    parent_sequence: None,
                    booking_date: day(),
                    value_date: d(value_date),
                    posting_type: t.to_string(),
                    adjustment: *adjustment,
                    amount: *amount,
                    txn_id: None,
                };
                let e = rules.entry(PRODUCT, &l).unwrap();
                (l, e)
            },
        )
        .collect()
}

/// (account, posting type, adjustment, value date, negative): the ledger's grouping.
type Group<'a> = (i64, &'a str, bool, &'a str, bool);

/// The ledger's summary of the same postings, grouped as its statement groups them.
fn summary(postings: &[P]) -> Vec<SummaryRow> {
    let mut groups: BTreeMap<Group, (u64, Decimal)> = BTreeMap::new();
    for (a, _, v, t, j, x) in postings {
        let g = groups
            .entry((*a, t, *j, v, *x < Decimal::ZERO))
            .or_default();
        g.0 += 1;
        g.1 += *x;
    }
    groups
        .into_iter()
        .map(
            |((account_id, t, adjustment, v, negative), (count, sum))| SummaryRow {
                account_id,
                product: PRODUCT.into(),
                product_version: 2,
                posting_type: t.into(),
                adjustment,
                value_date: d(v),
                negative,
                count,
                sum,
            },
        )
        .collect()
}

/// Write the day as the GL does: the files, then the manifest, put create-only.
async fn write(objects: &dyn ObjectStore, postings: &[P], accounts: &[i64], rules: &Rules) {
    let counts = Counts {
        accounts: accounts.to_vec(),
        accounts_failed: vec![],
    };
    let built = files::build(T, day(), &lines(postings, rules), &counts, rules.sha256()).unwrap();
    let prefix = files::prefix(T, day());
    for (name, bytes) in built.objects() {
        let path = Path::from(format!("{prefix}/{name}"));
        if name == MANIFEST {
            gl::write::put_manifest(objects, &path, bytes)
                .await
                .unwrap();
        } else {
            objects
                .put(&path, PutPayload::from_bytes(bytes.clone()))
                .await
                .unwrap();
        }
    }
}

async fn read_day(objects: &Arc<dyn ObjectStore>) -> GlDay {
    GlReader::new(objects.clone())
        .day(T, day())
        .await
        .unwrap()
        .expect("a closed day")
}

fn row(v: (i64, &str, Decimal, Decimal, i64)) -> ((i64, String), (Decimal, Decimal, i64)) {
    ((v.0, v.1.to_string()), (v.2, v.3, v.4))
}

/// Accounts 1 and 2: deposits of 100 and 50.25, a withdrawal of 30, and a fee refunded (−5).
fn postings() -> Vec<P> {
    vec![
        (1, 1, "2027-01-04", "deposit", false, dec!(100)),
        (1, 2, "2027-01-04", "fee", false, dec!(-5)),
        (2, 1, "2027-01-04", "deposit", false, dec!(50.25)),
        (2, 2, "2027-01-03", "withdrawal", false, dec!(30)),
    ]
}

#[tokio::test]
async fn a_day_the_gl_wrote_is_read_back() {
    let (_dir, objects) = local();
    let gl = GlReader::new(objects.clone());
    assert_eq!(gl.day(T, day()).await.unwrap(), None, "no manifest yet");
    let r = rules();
    write(objects.as_ref(), &postings(), &[1, 2, 3], &r).await;
    let read = read_day(&objects).await;
    assert_eq!(
        read,
        GlDay {
            accounts: vec![1, 2, 3],
            rules: r.sha256().to_string(),
            rows: BTreeMap::from([
                row((1, "cash", dec!(100), dec!(0), 1)),
                row((1, "customer_deposits", dec!(0), dec!(105), 2)),
                row((1, "fee_income", dec!(5), dec!(0), 1)),
                row((2, "cash", dec!(50.25), dec!(30), 2)),
                row((2, "customer_deposits", dec!(30), dec!(50.25), 2)),
            ]),
            damaged: vec![],
        }
    );
    // another transit or day is not closed
    assert_eq!(gl.day(T + 1, day()).await.unwrap(), None);
    assert_eq!(gl.day(T, d("2027-01-05")).await.unwrap(), None);
}

#[tokio::test]
async fn a_damaged_or_missing_file_is_listed_not_read() {
    let r = rules();
    let prefix = files::prefix(T, day());

    // accounts.parquet with one byte changed: damaged, and no rows read from it
    let (_dir, objects) = local();
    write(objects.as_ref(), &postings(), &[1, 2], &r).await;
    let path = Path::from(format!("{prefix}/{ACCOUNTS}"));
    let mut bytes = objects
        .get(&path)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap()
        .to_vec();
    let last = bytes.len() - 10;
    bytes[last] ^= 0xff;
    objects.put(&path, PutPayload::from(bytes)).await.unwrap();
    let read = read_day(&objects).await;
    assert_eq!(read.damaged, [ACCOUNTS]);
    assert!(read.rows.is_empty());
    assert_eq!(read.accounts, [1, 2]);

    // details.parquet missing: damaged; the account rows are still read
    let (_dir, objects) = local();
    write(objects.as_ref(), &postings(), &[1, 2], &r).await;
    objects
        .delete(&Path::from(format!("{prefix}/{DETAILS}")))
        .await
        .unwrap();
    let read = read_day(&objects).await;
    assert_eq!(read.damaged, [DETAILS]);
    assert_eq!(read.rows.len(), 5);
    // gl_check reports the damage and compares no rows
    let c = gl_check(T, day(), &[1, 2].into(), &summary(&postings()), &read, &r).unwrap();
    assert_eq!(c.damaged, [DETAILS]);
    assert!(c.differences.is_empty());
}

/// Write the GL's output of `postings` for `counted`, read it back, and check it.
async fn agrees(name: &str, postings: &[P], counted: &[i64]) {
    let r = rules();
    let (_dir, objects) = local();
    write(objects.as_ref(), postings, counted, &r).await;
    let gl = read_day(&objects).await;
    if !postings.is_empty() {
        assert!(!gl.rows.is_empty(), "{name}: rows read");
    }
    let counted: BTreeSet<i64> = counted.iter().copied().collect();
    let c = gl_check(T, day(), &counted, &summary(postings), &gl, &r).unwrap();
    assert!(!c.rules_mismatch, "{name}: {c:?}");
    assert!(c.differences.is_empty(), "{name}: {c:?}");
    assert!(c.missing_accounts.is_empty(), "{name}: {c:?}");
    assert!(c.unknown_accounts.is_empty(), "{name}: {c:?}");
    assert!(c.damaged.is_empty(), "{name}: {c:?}");
}

#[tokio::test]
async fn the_gls_own_output_agrees_with_gl_check_for_each_case() {
    // a deposit and a withdrawal, on two value dates
    agrees(
        "deposit and withdrawal",
        &[
            (1, 1, "2027-01-04", "deposit", false, dec!(120)),
            (1, 2, "2027-01-04", "deposit", false, dec!(80)),
            (1, 3, "2027-01-01", "withdrawal", false, dec!(50)),
        ],
        &[1],
    )
    .await;
    // a negative fee refund: the sides swap
    agrees(
        "fee refund",
        &[(1, 1, "2027-01-01", "fee", true, dec!(-5.00))],
        &[1],
    )
    .await;
    // a fee and a refund of the same type and value date: two rows, one of each sign
    agrees(
        "fee and refund",
        &[
            (1, 1, "2027-01-04", "fee", false, dec!(5)),
            (1, 2, "2027-01-04", "fee", false, dec!(-2)),
            (1, 3, "2027-01-04", "fee", false, dec!(1.5)),
        ],
        &[1],
    )
    .await;
    // a zero amount: legs and no money
    agrees(
        "zero",
        &[(1, 1, "2027-01-04", "deposit", false, dec!(0))],
        &[1],
    )
    .await;
    // the rules file the GL used is recon's: no mismatch (asserted in `agrees`)
    agrees(
        "same rules",
        &[(1, 1, "2027-01-04", "deposit", false, dec!(10))],
        &[1],
    )
    .await;
    // an account counted with no postings, and accounts with every mapped type
    agrees(
        "every type",
        &[
            (1, 1, "2027-01-04", "deposit", false, dec!(1000)),
            (1, 2, "2027-01-04", "accrual", false, dec!(0.0123456789)),
            (1, 3, "2027-01-04", "accrual", false, dec!(0.0000000001)),
            (1, 4, "2027-01-04", "capitalise", false, dec!(3.21)),
            (1, 5, "2027-01-04", "withholding_tax", false, dec!(0.96)),
            (1, 6, "2027-01-04", "fee_waived", false, dec!(2)),
            (3, 1, "2027-01-02", "withdrawal", true, dec!(-7.5)),
            (3, 2, "2027-01-04", "deposit", false, dec!(7.5)),
        ],
        &[1, 2, 3],
    )
    .await;
    // a day with no postings at all
    agrees("empty", &[], &[1, 2]).await;
}
