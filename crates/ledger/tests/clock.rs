mod support;

use ledger::LedgerError;
use ledger::clock::{self, Clock};
use support::d;

#[tokio::test]
async fn the_simulated_clock_is_unset_until_set_and_never_moves_back() {
    let db = support::start().await;
    let c = &db.client;
    assert!(matches!(
        clock::now(c, &ledger::prepared::Prepared::off(), Clock::Simulated).await,
        Err(LedgerError::Clock(_))
    ));
    let t: jiff::Timestamp = "2027-01-01T17:00:00Z".parse().unwrap();
    clock::set(c, t).await.unwrap();
    assert_eq!(
        clock::now(c, &ledger::prepared::Prepared::off(), Clock::Simulated)
            .await
            .unwrap(),
        t
    );
    clock::set(c, t).await.unwrap();
    let earlier: jiff::Timestamp = "2027-01-01T16:59:59Z".parse().unwrap();
    assert!(matches!(
        clock::set(c, earlier).await,
        Err(LedgerError::Clock(_))
    ));
    assert_eq!(
        clock::now(c, &ledger::prepared::Prepared::off(), Clock::Simulated)
            .await
            .unwrap(),
        t
    );
}

#[tokio::test]
async fn the_wall_clock_comes_from_the_database() {
    let db = support::start().await;
    let before = jiff::Timestamp::now();
    let now = clock::now(&db.client, &ledger::prepared::Prepared::off(), Clock::Wall)
        .await
        .unwrap();
    let after = jiff::Timestamp::now();
    let slack = jiff::SignedDuration::from_secs(5);
    assert!(now >= before - slack && now <= after + slack);
}

#[test]
fn the_date_is_the_transits_local_date() {
    let t: jiff::Timestamp = "2027-01-02T04:30:00Z".parse().unwrap();
    assert_eq!(clock::date_in(t, "America/Toronto").unwrap(), d(2027, 1, 1));
    assert_eq!(clock::date_in(t, "UTC").unwrap(), d(2027, 1, 2));
    assert!(matches!(
        clock::date_in(t, "Mars/Olympus"),
        Err(LedgerError::TimeZone(_))
    ));
}

#[test]
fn the_business_date_is_never_before_the_open_day() {
    assert_eq!(
        clock::business_date(d(2027, 1, 3), d(2027, 1, 1)),
        d(2027, 1, 3)
    );
    assert_eq!(
        clock::business_date(d(2027, 1, 1), d(2027, 1, 2)),
        d(2027, 1, 2)
    );
}
