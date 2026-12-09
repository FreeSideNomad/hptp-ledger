//! V3 on hand-made command records (no stack): the HTTP-level cases a short run may not draw.

use std::collections::HashMap;

use harness::verify::{self, Check, Sent};
use jiff::civil::Date;
use uuid::Uuid;

fn day() -> Date {
    "2027-02-01".parse().unwrap()
}

fn sent(txn_id: Uuid, status: Option<u16>, expected_status: u16, outcome: bool) -> Sent {
    Sent {
        txn_id,
        day: day(),
        account: Some(3),
        status,
        expected_status,
        outcome,
    }
}

#[test]
fn every_case_answered_as_it_must_be_has_no_finding() {
    let (a, dup, conflict, bad, unknown) = (
        Uuid::now_v7(),
        Uuid::now_v7(),
        Uuid::now_v7(),
        Uuid::now_v7(),
        Uuid::now_v7(),
    );
    let commands = [
        sent(a, Some(202), 202, true),
        sent(dup, Some(202), 202, true),
        sent(dup, Some(202), 202, false),
        sent(conflict, Some(202), 202, true),
        sent(conflict, Some(409), 409, false),
        sent(bad, Some(400), 400, false),
        sent(unknown, Some(404), 404, false),
    ];
    let counts = HashMap::from([(a, 1), (dup, 1), (conflict, 1)]);
    assert_eq!(verify::outcomes(&commands, &counts), vec![]);
}

#[test]
fn a_missing_or_doubled_outcome_is_a_finding() {
    let (a, b) = (Uuid::now_v7(), Uuid::now_v7());
    let commands = [sent(a, Some(202), 202, true), sent(b, Some(202), 202, true)];
    let counts = HashMap::from([(b, 2)]);
    let found = verify::outcomes(&commands, &counts);
    assert_eq!(found.len(), 2, "{found:?}");
    assert!(
        found
            .iter()
            .all(|f| f.check == Check::V3 && f.account == Some(3))
    );
    assert!(
        found
            .iter()
            .any(|f| f.detail.contains(&format!("{a} has 0")))
    );
    assert!(
        found
            .iter()
            .any(|f| f.detail.contains(&format!("{b} has 2")))
    );
}

#[test]
fn an_outcome_for_a_refused_command_is_a_finding() {
    let bad = Uuid::now_v7();
    let commands = [sent(bad, Some(400), 400, false)];
    let found = verify::outcomes(&commands, &HashMap::from([(bad, 1)]));
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].detail.contains("expected 0"), "{found:?}");
}

#[test]
fn an_unanswered_command_and_a_wrong_answer_are_findings() {
    let (lost, wrong) = (Uuid::now_v7(), Uuid::now_v7());
    let commands = [
        sent(lost, None, 202, true),
        sent(wrong, Some(202), 409, false),
    ];
    let found = verify::outcomes(&commands, &HashMap::new());
    assert_eq!(found.len(), 2, "{found:?}");
    assert!(found[0].detail.contains("never answered"), "{found:?}");
    assert!(
        found[1].detail.contains("answered 202, expected 409"),
        "{found:?}"
    );
}
