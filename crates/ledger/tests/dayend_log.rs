//! On its own test binary: it captures logs with a thread-local subscriber, which tracing's
//! shared callsite cache can miss while other tests run in parallel threads.
mod support;

use ledger::dayend;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use support::{broken_v2, d};
use transaction_rules::{
    Account, AccountTypeRuntime, ExternalTransaction, OpenParams, PostOutcome,
};

/// Opened 1 January 2027 with `amount` deposited; postings taken.
fn opened(rt: &AccountTypeRuntime, amount: Decimal) -> Account {
    let mut acc = rt
        .open_live(OpenParams {
            start_date: Some(d(2027, 1, 1)),
            ..Default::default()
        })
        .unwrap();
    let deposit = ExternalTransaction {
        transaction_type: "deposit".into(),
        amount,
        value_date: d(2027, 1, 1),
    };
    assert_eq!(rt.post(&mut acc, &deposit).unwrap(), PostOutcome::Posted);
    rt.take_postings(&mut acc);
    acc
}

/// The log lines written while `f` runs.
fn logged(f: impl FnOnce()) -> String {
    use std::sync::{Arc, Mutex};
    #[derive(Clone)]
    struct Buf(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Buf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let buf = Buf(Arc::new(Mutex::new(Vec::new())));
    let out = buf.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || out.clone())
        .with_ansi(false)
        .finish();
    tracing::subscriber::with_default(subscriber, f);
    String::from_utf8(buf.0.lock().unwrap().clone()).unwrap()
}

#[test]
fn a_failed_day_end_is_logged_with_its_account() {
    let broken = broken_v2();
    let mut acc = opened(&broken, dec!(950000));
    let log = logged(|| {
        dayend::roll_to(
            &broken,
            42,
            &mut acc,
            d(2027, 1, 1),
            None,
            None,
            d(2027, 1, 2),
            false,
            d(2027, 1, 2),
        )
        .unwrap();
        dayend::pending_or_flag(&broken, 42, &acc, d(2027, 1, 1)).unwrap();
    });
    assert_eq!(log.matches("account_id=42").count(), 2, "{log}");
}
