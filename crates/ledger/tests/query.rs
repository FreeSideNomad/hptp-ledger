//! The account views (account UI spec, T5 and D6): pages of accounts by a bounded keyset scan,
//! one account's stored state, and its postings.
mod support;

use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use ledger::query::{self, Filter, Page, Status};
use ledger::store::Stamps;
use rust_decimal_macros::dec;
use support::{SIM, at, d, v2};
use tokio_postgres::Client;
use transaction_rules::AccountTypeRuntime;
use uuid::Uuid;

async fn open(c: &mut Client, rt: &AccountTypeRuntime) -> i64 {
    open::open_account(
        c,
        rt,
        SIM,
        &OpenAccount {
            txn_id: Uuid::now_v7(),
            transit_id: 1,
        },
        Stamps::NONE,
    )
    .await
    .unwrap()
    .account_id
}

/// 250 accounts: 50 opened, 200 copies of them; every 10th copy flagged, every 7th of version 1.
async fn accounts(c: &mut Client, rt: &AccountTypeRuntime) -> Vec<(i64, i32, bool)> {
    at(c, "2027-01-01T09:00").await;
    for _ in 0..50 {
        open(c, rt).await;
    }
    c.batch_execute(
        "INSERT INTO account (transit_id, product, product_version, opened_on, open_day,
                              engine_state, pending, version, day_end_failed)
         SELECT a.transit_id, a.product,
                CASE WHEN g % 7 = 0 THEN 1 ELSE a.product_version END,
                a.opened_on, a.open_day, a.engine_state,
                CASE WHEN g % 10 = 0 THEN NULL ELSE a.pending END, a.version,
                CASE WHEN g % 10 = 0 THEN a.open_day END
         FROM generate_series(1, 200) g JOIN account a ON a.id = 1 + (g % 50)",
    )
    .await
    .unwrap();
    c.query(
        "SELECT id, product_version, day_end_failed IS NOT NULL FROM account ORDER BY id",
        &[],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| (r.get(0), r.get(1), r.get(2)))
    .collect()
}

/// Every id a walk of pages visits, and how many pages it took.
async fn walk(c: &Client, rt: &AccountTypeRuntime, f: Filter, scan: i64) -> (Vec<i64>, Vec<Page>) {
    let mut ids = Vec::new();
    let mut pages = Vec::new();
    let mut filter = f;
    loop {
        let page = query::list(c, rt, &filter, scan).await.unwrap();
        ids.extend(page.accounts.iter().map(|a| a.id));
        let next = page.next;
        pages.push(page);
        match next {
            Some(n) => filter.after = Some(n),
            None => break,
        }
        assert!(pages.len() < 1000, "the walk does not end");
    }
    (ids, pages)
}

#[tokio::test]
async fn keyset_pages_cover_every_matching_account_once_in_order() {
    let mut db = support::start().await;
    // An autovacuum pass would set `reltuples` before the test's own ANALYZE.
    db.client
        .batch_execute("ALTER TABLE account SET (autovacuum_enabled = off)")
        .await
        .unwrap();
    let rt = v2();
    let all = accounts(&mut db.client, &rt).await;
    assert_eq!(all.len(), 250);
    let c = &db.client;
    let base = Filter {
        limit: 20,
        ..Default::default()
    };

    let (ids, pages) = walk(c, &rt, base.clone(), 100).await;
    assert_eq!(ids, all.iter().map(|a| a.0).collect::<Vec<_>>());
    assert!(
        pages.iter().all(|p| p.estimate.is_none()),
        "not analysed yet"
    );

    // flagged ones: few per 100 scanned, so short and empty pages that still carry `next`
    let f = Filter {
        status: Some(Status::DayEndFailed),
        ..base.clone()
    };
    let (ids, pages) = walk(c, &rt, f, 100).await;
    let flagged: Vec<_> = all.iter().filter(|a| a.2).map(|a| a.0).collect();
    assert_eq!(ids, flagged);
    assert!(pages.len() > 1);
    assert!(pages[..pages.len() - 1].iter().all(|p| p.next.is_some()));
    assert!(pages.iter().any(|p| p.accounts.len() < 20));

    let f = Filter {
        status: Some(Status::Ok),
        version: Some(1),
        ..base.clone()
    };
    let (ids, _) = walk(c, &rt, f, 100).await;
    let v1_ok: Vec<_> = all
        .iter()
        .filter(|a| a.1 == 1 && !a.2)
        .map(|a| a.0)
        .collect();
    assert_eq!(ids, v1_ok);
    assert!(!ids.is_empty());

    // a number: the page starts there
    let f = Filter {
        from: Some(all[123].0),
        ..base.clone()
    };
    let page = query::list(c, &rt, &f, 100).await.unwrap();
    assert_eq!(page.accounts[0].id, all[123].0);
    assert_eq!(page.accounts.len(), 20);

    // past the end: empty, no next
    let f = Filter {
        from: Some(1_000_000),
        ..base.clone()
    };
    let page = query::list(c, &rt, &f, 100).await.unwrap();
    assert!(page.accounts.is_empty());
    assert_eq!(page.next, None);

    // a version-1 account is not named after v2's positions
    let v1 = all.iter().find(|a| a.1 == 1).unwrap().0;
    let page = query::list(
        c,
        &rt,
        &Filter {
            from: Some(v1),
            limit: 1,
            ..Default::default()
        },
        100,
    )
    .await
    .unwrap();
    assert_eq!(page.accounts[0].balance.as_ref().unwrap().name, "p0");

    c.batch_execute("ANALYZE account").await.unwrap();
    let page = query::list(c, &rt, &base, query::SCAN).await.unwrap();
    assert_eq!(page.estimate, Some(250));
    assert!(
        query::list(c, &rt, &Filter { limit: 0, ..base }, 100)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn an_account_shows_its_stored_state_and_its_postings_page_by_page() {
    let mut db = support::start().await;
    let rt = v2();
    at(&db.client, "2027-01-01T09:00").await;
    let id = open(&mut db.client, &rt).await;
    for (amount, kind) in [
        (dec!(1000.00), Kind::Deposit),
        (dec!(100.00), Kind::Withdrawal),
    ] {
        let cmd = Posting {
            txn_id: Uuid::now_v7(),
            account_id: id,
            kind,
            amount,
            value_date: d(2027, 1, 1),
            accepted_on: None,
        };
        commands::post(&mut db.client, &rt, SIM, &cmd, Stamps::NONE)
            .await
            .unwrap();
    }
    // the clock moves on; the account is not rolled yet
    at(&db.client, "2027-01-04T09:00").await;
    let c = &db.client;
    let a = query::detail(c, &rt, SIM, id).await.unwrap();
    assert!(a.matches);
    assert_eq!(
        (a.open_day, a.business_date),
        (d(2027, 1, 1), d(2027, 1, 4))
    );
    // the request window (5 days) is cut by the opening day
    assert_eq!(a.earliest_value_date, d(2027, 1, 1));
    assert_eq!(a.state.positions[0].name, "balance");
    assert_eq!(a.state.positions[0].amount, dec!(900));
    let pending = a.state.pending.unwrap();
    assert_eq!(pending.day, d(2027, 1, 1));
    assert!(
        pending
            .postings
            .iter()
            .any(|t| t.transaction_type == "accrual")
    );
    assert!(matches!(
        query::detail(c, &rt, SIM, 999_999).await,
        Err(ledger::view::ViewError::NotFound(_))
    ));

    let first = query::postings(c, &rt, id, None, 1).await.unwrap();
    assert_eq!(first.postings.len(), 1);
    assert_eq!(first.postings[0].posting.transaction_type, "withdrawal");
    assert_eq!(first.postings[0].booking_date, d(2027, 1, 1));
    assert!(first.postings[0].txn_id.is_some());
    let second = query::postings(c, &rt, id, first.next, 1).await.unwrap();
    assert_eq!(second.postings[0].posting.transaction_type, "deposit");
    assert_eq!(second.next, None);
    assert!(query::postings(c, &rt, 999_999, None, 10).await.is_err());
}
