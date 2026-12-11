//! Recon by query's ledger reads (plan 9b, Task 4) against a migrated PostgreSQL 17, seeded
//! directly. Every read runs as the `ledger_repair` role.
use jiff::civil::Date;
use recon::error::ReconError;
use recon::ledger::{LATER_SQL, LedgerChunk, LedgerReader, Products, SUMMARY_SQL};
use recon::shapes::{LedgerAccount, SummaryRow};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use tokio_postgres::Client;
use transaction_rules::AccountType;

const V2: &str = "everyday_savings";
/// Product version 2 renamed, with `deposit` and `withdrawal` swapped: type 0 is a withdrawal.
const OTHER: &str = "other_savings";

// product version 2's type numbers
const DEPOSIT: i16 = 0;
const WITHDRAWAL: i16 = 1;
const FEE: i16 = 6;

fn d(s: &str) -> Date {
    s.parse().unwrap()
}

fn savings() -> AccountType {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../products/everyday_savings.v2.json");
    ledger::product::load(&path).unwrap().product().clone()
}

fn other() -> AccountType {
    let mut p = savings();
    p.name = OTHER.into();
    p.version = 1;
    p.transaction_types.swap(0, 1);
    p
}

fn products() -> Products {
    Products::new([savings(), other()])
}

struct Env {
    /// The ledger, as its owner: seeds the tables.
    owner: Client,
    repair_url: String,
    _pg: ContainerAsync<Postgres>,
}

/// The ledger migrated, the `ledger_repair` role, and transits 1, 2 and 3.
async fn start() -> Env {
    let pg = Postgres::default()
        .with_tag("17-alpine")
        .start()
        .await
        .unwrap();
    let port = pg.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    let mut owner = ledger::db::connect(&url).await.unwrap();
    ledger::db::migrate(&mut owner).await.unwrap();
    owner
        .batch_execute(
            "CREATE ROLE ledger_repair LOGIN PASSWORD 'repair';
             GRANT SELECT ON account, ledger_entry TO ledger_repair;",
        )
        .await
        .unwrap();
    for t in [1, 2, 3] {
        ledger::open::create_transit(&owner, t, "America/Toronto")
            .await
            .unwrap();
    }
    Env {
        owner,
        repair_url: format!("postgres://ledger_repair:repair@127.0.0.1:{port}/postgres"),
        _pg: pg,
    }
}

impl Env {
    async fn reader(&self) -> LedgerReader {
        LedgerReader::connect(&self.repair_url, products())
            .await
            .unwrap()
    }

    /// An account of `product` (version 2 of `everyday_savings`, else `other_savings` v1),
    /// with seven positions, the first `balance`.
    #[allow(clippy::too_many_arguments)]
    async fn account(
        &self,
        id: i64,
        transit: i32,
        product: &str,
        opened_on: &str,
        open_day: &str,
        balance: Decimal,
    ) {
        let version: i32 = if product == V2 { 2 } else { 1 };
        self.account_as(id, transit, product, version, opened_on, open_day, balance)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn account_as(
        &self,
        id: i64,
        transit: i32,
        product: &str,
        version: i32,
        opened_on: &str,
        open_day: &str,
        balance: Decimal,
    ) {
        let mut positions = vec![Decimal::ZERO; 7];
        positions[0] = balance;
        positions[2] = dec!(1.25);
        // the shape the ledger stores: its product's, or none for a product recon does not run
        let shape = [savings(), other()]
            .into_iter()
            .find(|p| p.name == product && p.version as i32 == version)
            .map_or(0, |p| p.shape_hash());
        let state = serde_json::json!({ "positions": positions, "shape": shape });
        self.owner
            .execute(
                "INSERT INTO account (id, transit_id, product, product_version, opened_on,
                                      open_day, engine_state, version)
                 VALUES ($1, $2, $3, $4, $5::text::date, $6::text::date, $7, 0)",
                &[
                    &id, &transit, &product, &version, &opened_on, &open_day, &state,
                ],
            )
            .await
            .unwrap();
    }

    #[allow(clippy::too_many_arguments)]
    async fn entry(
        &self,
        account: i64,
        sequence: i64,
        booked: &str,
        value: &str,
        txn_type: i16,
        amount: Decimal,
        adjustment: bool,
    ) {
        self.owner
            .execute(
                "INSERT INTO ledger_entry (account_id, sequence, booking_date, value_date,
                                           txn_type, amount, system_generated, adjustment)
                 VALUES ($1, $2, $3::text::date, $4::text::date, $5, $6, false, $7)",
                &[
                    &account,
                    &sequence,
                    &booked,
                    &value,
                    &txn_type,
                    &amount,
                    &adjustment,
                ],
            )
            .await
            .unwrap();
    }
}

#[allow(clippy::too_many_arguments)]
fn row(
    account_id: i64,
    product: &str,
    posting_type: &str,
    adjustment: bool,
    value_date: &str,
    negative: bool,
    count: u64,
    sum: Decimal,
) -> SummaryRow {
    SummaryRow {
        account_id,
        product: product.into(),
        product_version: if product == V2 { 2 } else { 1 },
        posting_type: posting_type.into(),
        adjustment,
        value_date: d(value_date),
        negative,
        count,
        sum,
    }
}

fn ids(c: &LedgerChunk) -> Vec<i64> {
    c.accounts.iter().map(|a| a.0).collect()
}

fn summarised(c: &LedgerChunk) -> Vec<i64> {
    let mut v: Vec<i64> = c.summary.iter().map(|r| r.account_id).collect();
    v.dedup();
    v
}

#[tokio::test]
async fn transits_closed_through_ended_first_opened_and_held() {
    let env = start().await;
    env.account(10, 1, V2, "2027-01-01", "2027-01-05", dec!(0))
        .await;
    env.account(11, 1, V2, "2027-01-02", "2027-01-04", dec!(0))
        .await;
    env.account(12, 1, V2, "2027-01-06", "2027-01-06", dec!(0))
        .await;
    env.account(20, 2, V2, "2027-01-03", "2027-01-07", dec!(0))
        .await;
    let mut r = env.reader().await;

    // the connection: the repair role, the statement timeout, the name
    let c = r.client();
    let who = c
        .query_one(
            "SELECT current_user::text, current_setting('statement_timeout'),
                    current_setting('application_name')",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        (who.get::<_, String>(0), who.get::<_, String>(1)),
        ("ledger_repair".into(), "30s".into())
    );
    assert_eq!(who.get::<_, String>(2), recon::ledger::APPLICATION_NAME);

    // transit 3 has no accounts
    assert_eq!(r.transits().await.unwrap(), [1, 2]);
    assert_eq!(r.closed_through(3).await.unwrap(), None);
    assert!(!r.ended(3, d("2027-01-04")).await.unwrap());
    assert_eq!(r.first_opened(3).await.unwrap(), None);
    assert_eq!(r.held(3, d("2027-01-04")).await.unwrap(), Vec::<i64>::new());

    assert_eq!(r.closed_through(1).await.unwrap(), Some(d("2027-01-03")));
    assert_eq!(r.closed_through(2).await.unwrap(), Some(d("2027-01-06")));
    assert!(r.ended(1, d("2027-01-04")).await.unwrap());
    assert!(r.ended(1, d("2027-01-05")).await.unwrap());
    assert!(!r.ended(1, d("2027-01-06")).await.unwrap());
    assert_eq!(r.first_opened(1).await.unwrap(), Some(d("2027-01-01")));
    assert_eq!(r.first_opened(2).await.unwrap(), Some(d("2027-01-03")));
    // counted on D and not past it; 12 opened after the 5th is not counted
    assert_eq!(r.held(1, d("2027-01-04")).await.unwrap(), [11]);
    assert_eq!(r.held(1, d("2027-01-05")).await.unwrap(), [10, 11]);
    assert_eq!(r.held(1, d("2027-01-03")).await.unwrap(), Vec::<i64>::new());
}

#[tokio::test]
async fn a_chunk_summary_groups_products_signs_and_value_dates() {
    let env = start().await;
    env.account(1, 1, V2, "2027-01-01", "2027-01-05", dec!(0))
        .await;
    env.account(2, 1, OTHER, "2027-01-02", "2027-01-05", dec!(0))
        .await;
    // account 1 on the 4th: two deposits value-dated the 4th, one back-valued to the 2nd, a fee
    // and a fee refund of the same type, and an adjusted fee
    env.entry(1, 1, "2027-01-04", "2027-01-04", DEPOSIT, dec!(100), false)
        .await;
    env.entry(1, 2, "2027-01-04", "2027-01-04", DEPOSIT, dec!(50.5), false)
        .await;
    env.entry(1, 3, "2027-01-04", "2027-01-02", DEPOSIT, dec!(25), false)
        .await;
    env.entry(1, 4, "2027-01-04", "2027-01-04", FEE, dec!(5), false)
        .await;
    env.entry(1, 5, "2027-01-04", "2027-01-04", FEE, dec!(-2), false)
        .await;
    env.entry(1, 6, "2027-01-04", "2027-01-04", FEE, dec!(3), true)
        .await;
    // other days are not read
    env.entry(1, 7, "2027-01-03", "2027-01-03", DEPOSIT, dec!(999), false)
        .await;
    env.entry(1, 8, "2027-01-05", "2027-01-05", DEPOSIT, dec!(999), false)
        .await;
    // account 2's type 0 is a withdrawal in its own product
    env.entry(2, 1, "2027-01-04", "2027-01-04", 0, dec!(30), false)
        .await;
    let mut r = env.reader().await;
    let c = r.chunk(1, 0, 100, d("2027-01-04")).await.unwrap();
    assert_eq!(
        c.accounts,
        vec![
            (1, V2.into(), 2, d("2027-01-01"), d("2027-01-05")),
            (2, OTHER.into(), 1, d("2027-01-02"), d("2027-01-05")),
        ]
    );
    assert_eq!(
        c.summary,
        vec![
            row(1, V2, "deposit", false, "2027-01-02", false, 1, dec!(25)),
            row(1, V2, "deposit", false, "2027-01-04", false, 2, dec!(150.5)),
            row(1, V2, "fee", false, "2027-01-04", false, 1, dec!(5)),
            row(1, V2, "fee", false, "2027-01-04", true, 1, dec!(-2)),
            row(1, V2, "fee", true, "2027-01-04", false, 1, dec!(3)),
            row(
                2,
                OTHER,
                "withdrawal",
                false,
                "2027-01-04",
                false,
                1,
                dec!(30)
            ),
        ]
    );
}

#[tokio::test]
async fn another_transits_postings_on_the_day_are_not_read() {
    let env = start().await;
    env.account(1, 1, V2, "2027-01-01", "2027-01-05", dec!(0))
        .await;
    env.account(2, 2, V2, "2027-01-01", "2027-01-05", dec!(0))
        .await;
    env.account(3, 1, V2, "2027-01-01", "2027-01-05", dec!(0))
        .await;
    env.entry(1, 1, "2027-01-04", "2027-01-04", DEPOSIT, dec!(10), false)
        .await;
    env.entry(2, 1, "2027-01-04", "2027-01-04", DEPOSIT, dec!(20), false)
        .await;
    let mut r = env.reader().await;
    let c = r.chunk(1, 0, 100, d("2027-01-04")).await.unwrap();
    // 3 has no posting on the day: an account, no summary row
    assert_eq!(ids(&c), [1, 3]);
    assert_eq!(
        c.summary,
        [row(
            1,
            V2,
            "deposit",
            false,
            "2027-01-04",
            false,
            1,
            dec!(10)
        )]
    );
    let c = r.chunk(2, 0, 100, d("2027-01-04")).await.unwrap();
    assert_eq!((ids(&c), summarised(&c)), (vec![2], vec![2]));
}

#[tokio::test]
async fn a_transit_is_read_by_keyset_in_chunks_of_two() {
    let env = start().await;
    for (id, transit) in [(1, 1), (2, 2), (3, 1), (4, 2), (5, 1)] {
        env.account(id, transit, V2, "2027-01-01", "2027-01-05", dec!(0))
            .await;
        env.entry(id, 1, "2027-01-04", "2027-01-04", DEPOSIT, dec!(1), false)
            .await;
    }
    let mut r = env.reader().await;
    let day = d("2027-01-04");
    let first = r.chunk(1, 0, 2, day).await.unwrap();
    assert_eq!((ids(&first), summarised(&first)), (vec![1, 3], vec![1, 3]));
    let second = r.chunk(1, 3, 2, day).await.unwrap();
    assert_eq!((ids(&second), summarised(&second)), (vec![5], vec![5]));
    let third = r.chunk(1, 5, 2, day).await.unwrap();
    assert_eq!(third, LedgerChunk::default());
}

#[tokio::test]
async fn positions_work_from_each_accounts_own_x_and_return_the_current_open_day() {
    let env = start().await;
    env.account(1, 1, V2, "2027-01-01", "2027-01-07", dec!(500))
        .await;
    env.account(2, 1, OTHER, "2027-01-01", "2027-01-06", dec!(80))
        .await;
    // account 1, X = the 4th: the 4th is not later
    env.entry(1, 1, "2027-01-04", "2027-01-04", DEPOSIT, dec!(100), false)
        .await;
    env.entry(1, 2, "2027-01-05", "2027-01-05", DEPOSIT, dec!(10), false)
        .await;
    env.entry(1, 3, "2027-01-05", "2027-01-03", DEPOSIT, dec!(5), false)
        .await;
    env.entry(1, 4, "2027-01-05", "2027-01-05", FEE, dec!(1), false)
        .await;
    env.entry(1, 5, "2027-01-06", "2027-01-06", WITHDRAWAL, dec!(7), false)
        .await;
    // account 2, X = the 5th: only the 6th is later; its type 0 is a withdrawal
    env.entry(2, 1, "2027-01-05", "2027-01-05", 0, dec!(9), false)
        .await;
    env.entry(2, 2, "2027-01-06", "2027-01-06", 0, dec!(4), false)
        .await;
    let mut r = env.reader().await;
    let mut positions = vec![Decimal::ZERO; 7];
    positions[2] = dec!(1.25);
    let with = |balance: Decimal| {
        let mut p = positions.clone();
        p[0] = balance;
        p
    };
    let asked = [
        (2, d("2027-01-05")),
        (1, d("2027-01-04")),
        // not in the ledger: left out
        (99, d("2027-01-04")),
    ];
    let read = r.positions(&asked).await.unwrap();
    assert_eq!(
        read,
        vec![
            LedgerAccount {
                id: 1,
                product: V2.into(),
                product_version: 2,
                open_day: d("2027-01-07"),
                positions: with(dec!(500)),
                as_of: d("2027-01-04"),
                later: vec![
                    (d("2027-01-05"), "deposit".into(), dec!(15)),
                    (d("2027-01-05"), "fee".into(), dec!(1)),
                    (d("2027-01-06"), "withdrawal".into(), dec!(7)),
                ],
            },
            LedgerAccount {
                id: 2,
                product: OTHER.into(),
                product_version: 1,
                open_day: d("2027-01-06"),
                positions: with(dec!(80)),
                as_of: d("2027-01-05"),
                later: vec![(d("2027-01-06"), "withdrawal".into(), dec!(4))],
            },
        ]
    );
    // the open day is read each time: a roll shows on the next read
    env.owner
        .execute(
            "UPDATE account SET open_day = '2027-01-08' WHERE id = 1",
            &[],
        )
        .await
        .unwrap();
    let read = r.positions(&asked[1..2]).await.unwrap();
    assert_eq!(read[0].open_day, d("2027-01-08"));
    assert!(r.positions(&[]).await.unwrap().is_empty());
    // an account asked twice, at two X, would mix its later postings: refused
    assert!(matches!(
        r.positions(&[(1, d("2027-01-04")), (1, d("2027-01-05"))]).await,
        Err(ReconError::Ledger(m)) if m.contains("twice")
    ));
}

#[tokio::test]
async fn positions_read_the_engine_state_the_ledger_writes() {
    let mut env = start().await;
    let rt = ledger::product::load(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../products/everyday_savings.v2.json"),
    )
    .unwrap();
    let at = "2027-01-04T10:00:00[America/Toronto]"
        .parse::<jiff::ZonedDateTime>()
        .unwrap()
        .timestamp();
    ledger::clock::set(&env.owner, at).await.unwrap();
    let opened = ledger::open::open_account(
        &mut env.owner,
        &rt,
        ledger::clock::Clock::Simulated,
        &ledger::open::OpenAccount {
            txn_id: uuid::Uuid::now_v7(),
            transit_id: 1,
        },
        ledger::store::Stamps::NONE,
    )
    .await
    .unwrap();
    ledger::commands::post(
        &mut env.owner,
        &rt,
        ledger::clock::Clock::Simulated,
        &ledger::commands::Posting {
            txn_id: uuid::Uuid::now_v7(),
            account_id: opened.account_id,
            kind: ledger::commands::Kind::Deposit,
            amount: dec!(123.45),
            value_date: d("2027-01-04"),
            accepted_on: None,
        },
        ledger::store::Stamps::NONE,
    )
    .await
    .unwrap();
    let mut r = env.reader().await;
    let x = d("2027-01-03");
    let read = r.positions(&[(opened.account_id, x)]).await.unwrap();
    let mut repair = ledger::db::connect(&env.repair_url).await.unwrap();
    let snapshot = ledger::repair::read_account(&mut repair, rt.product(), opened.account_id, x)
        .await
        .unwrap()
        .unwrap();
    let a = &read[0];
    assert_eq!(a.as_of, x);
    assert_eq!(a.open_day, snapshot.open_day);
    assert_eq!(
        a.positions,
        snapshot
            .positions
            .iter()
            .map(|(_, v)| *v)
            .collect::<Vec<_>>()
    );
    assert_eq!(a.positions[0], dec!(123.45));
    assert_eq!(
        a.later,
        vec![(d("2027-01-04"), "deposit".to_string(), dec!(123.45))]
    );
}

#[tokio::test]
async fn exists_returns_the_ledgers_accounts_with_their_opening() {
    let env = start().await;
    env.account(1, 1, V2, "2027-01-01", "2027-01-05", dec!(0))
        .await;
    env.account(2, 2, V2, "2027-01-03", "2027-01-05", dec!(0))
        .await;
    let r = env.reader().await;
    assert_eq!(
        r.exists(&[99, 2, 1]).await.unwrap(),
        [(1, d("2027-01-01")), (2, d("2027-01-03"))]
    );
    assert!(r.exists(&[]).await.unwrap().is_empty());
}

#[tokio::test]
async fn an_unknown_product_version_or_type_is_an_error() {
    let env = start().await;
    env.account_as(1, 1, V2, 9, "2027-01-01", "2027-01-05", dec!(0))
        .await;
    env.account(2, 2, V2, "2027-01-01", "2027-01-05", dec!(0))
        .await;
    env.entry(2, 1, "2027-01-04", "2027-01-04", 42, dec!(1), false)
        .await;
    env.account_as(3, 3, "invented", 1, "2027-01-01", "2027-01-05", dec!(0))
        .await;
    let mut r = env.reader().await;
    let day = d("2027-01-04");
    // an unknown version, even with no postings on the day
    assert!(matches!(
        r.chunk(1, 0, 10, day).await,
        Err(ReconError::UnknownProduct(_))
    ));
    assert!(matches!(
        r.positions(&[(1, day)]).await,
        Err(ReconError::UnknownProduct(_))
    ));
    assert!(matches!(
        r.chunk(2, 0, 10, day).await,
        Err(ReconError::UnknownPostingType(_))
    ));
    assert!(matches!(
        r.positions(&[(2, d("2027-01-03"))]).await,
        Err(ReconError::UnknownPostingType(_))
    ));
    assert!(matches!(
        r.chunk(3, 0, 10, day).await,
        Err(ReconError::UnknownProduct(_))
    ));
}

/// Every line of the plan of `sql` with `params`, with sequential scans off.
async fn plan(
    r: &mut LedgerReader,
    sql: &str,
    params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
) -> String {
    let c = r.client();
    c.batch_execute("SET enable_seqscan = off").await.unwrap();
    let rows = c.query(&format!("EXPLAIN {sql}"), params).await.unwrap();
    rows.iter()
        .map(|r| r.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
async fn the_summary_and_positions_statements_probe_ledger_entry_by_index() {
    let env = start().await;
    env.owner
        .batch_execute(
            "INSERT INTO account (id, transit_id, product, product_version, opened_on, open_day,
                                  engine_state, version)
             SELECT a, 1 + a % 3, 'everyday_savings', 2, '2027-01-01', '2027-01-09',
                    '{\"positions\": [\"0\",\"0\",\"0\",\"0\",\"0\",\"0\",\"0\"]}', 0
             FROM generate_series(1, 300) a;
             INSERT INTO ledger_entry (account_id, sequence, booking_date, value_date, txn_type,
                                       amount, system_generated, adjustment)
             SELECT a, s, date '2027-01-01' + (s % 8), date '2027-01-01' + (s % 8), 0, s, false,
                    false
             FROM generate_series(1, 300) a, generate_series(1, 40) s;
             ANALYZE account; ANALYZE ledger_entry;",
        )
        .await
        .unwrap();
    let mut r = env.reader().await;
    let ids: Vec<i64> = (1..=50).map(|i| i * 3).collect();
    let xs: Vec<String> = ids.iter().map(|_| "2027-01-05".to_string()).collect();
    let summary = plan(&mut r, SUMMARY_SQL, &[&ids, &"2027-01-04"]).await;
    probes_by_account_and_booking_date(&summary);
    let later = plan(&mut r, LATER_SQL, &[&ids, &xs]).await;
    probes_by_account_and_booking_date(&later);
}

/// The plan reads `ledger_entry` through `ledger_entry_account_booking`, with `booking_date` in
/// the index condition: a probe per account that reads only the booking dates asked for. Any
/// other index (the primary key, `ledger_entry_value_date`) would walk every booking date.
fn probes_by_account_and_booking_date(plan: &str) {
    assert!(!plan.contains("Seq Scan on ledger_entry"), "{plan}");
    // `Index Scan using ledger_entry_account_booking on ledger_entry`, or a bitmap scan of it
    assert!(
        plan.contains("using ledger_entry_account_booking on ledger_entry")
            || plan.contains("Bitmap Index Scan on ledger_entry_account_booking"),
        "{plan}"
    );
    let mut lines = plan
        .lines()
        .skip_while(|l| !l.contains("ledger_entry_account_booking"));
    lines.next();
    let cond = lines
        .next()
        .filter(|l| l.contains("Index Cond"))
        .unwrap_or_else(|| panic!("no index condition under the index scan: {plan}"));
    assert!(
        cond.contains("account_id") && cond.contains("booking_date"),
        "{plan}"
    );
}

#[tokio::test]
async fn an_account_stored_with_another_shape_is_refused() {
    let env = start().await;
    env.account(1, 1, V2, "2027-01-01", "2027-01-05", dec!(0))
        .await;
    // the same name and version, saved under a product whose types are in another order
    env.owner
        .execute(
            "UPDATE account SET engine_state = jsonb_set(engine_state, '{shape}', $1)
             WHERE id = 1",
            &[&serde_json::json!(other().shape_hash())],
        )
        .await
        .unwrap();
    let mut r = env.reader().await;
    let day = d("2027-01-04");
    for e in [
        r.chunk(1, 0, 10, day).await.err(),
        r.positions(&[(1, day)]).await.err(),
    ] {
        assert!(
            matches!(&e, Some(ReconError::UnknownProduct(m)) if m.contains("shape")),
            "{e:?}"
        );
    }
}
