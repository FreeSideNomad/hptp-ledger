//! V3 on hand-made command records (no stack): each rule of the answer contract (sync-posting
//! spec, "The load harness under the contract"), and the HTTP-level cases a short run may not
//! draw.

use std::collections::HashMap;

use harness::verify::{self, Check, ExpectedAnswer, Finding, OutcomeKind, Reply, Sent};
use jiff::civil::Date;
use serde_json::json;
use uuid::Uuid;

fn day() -> Date {
    "2027-02-01".parse().unwrap()
}

/// A command for account 3, its body `body`, last answered `reply`, expected `expected`.
fn sent(txn_id: Uuid, body: u64, reply: Option<Reply>, expected: ExpectedAnswer) -> Sent {
    Sent {
        txn_id,
        body_key: body,
        day: day(),
        account: Some(3),
        reply,
        expected,
        unpredictable: false,
    }
}

fn opened(txn_id: Uuid) -> Reply {
    Reply::of(
        201,
        Some(
            &json!({ "txn_id": txn_id, "status": "opened", "account_id": 3, "opened_on": "2027-02-01" }),
        ),
    )
}

fn accepted(txn_id: Uuid) -> Reply {
    Reply::of(
        200,
        Some(
            &json!({ "txn_id": txn_id, "status": "accepted", "booking_date": "2027-02-01",
                      "value_date": "2027-02-01", "version": 4 }),
        ),
    )
}

fn rejected(txn_id: Uuid, reason: &str) -> Reply {
    Reply::of(
        422,
        Some(
            &json!({ "txn_id": txn_id, "status": "rejected", "reason": reason,
                      "rule": "non_negative_balance", "version": 4 }),
        ),
    )
}

fn labelled(status: u16, txn_id: Uuid, label: &str) -> Reply {
    Reply::of(
        status,
        Some(&json!({ "txn_id": txn_id, "status": label, "problems": [] })),
    )
}

fn plain(status: u16) -> Reply {
    Reply::of(status, Some(&json!({ "problems": ["something"] })))
}

fn kind(event_type: &str, reason: Option<&str>) -> OutcomeKind {
    (event_type.to_string(), reason.map(str::to_string))
}

fn unresolved(found: &[Finding]) -> usize {
    found
        .iter()
        .filter(|f| f.check == Check::V3 && f.detail.starts_with(verify::UNRESOLVED))
        .count()
}

#[test]
fn every_case_answered_as_it_must_be_has_no_finding() {
    let (open, a, dup, conflict, bad, unknown, poor) = (
        Uuid::now_v7(),
        Uuid::now_v7(),
        Uuid::now_v7(),
        Uuid::now_v7(),
        Uuid::now_v7(),
        Uuid::now_v7(),
        Uuid::now_v7(),
    );
    let commands = [
        sent(open, 1, Some(opened(open)), ExpectedAnswer::Opened),
        sent(a, 2, Some(accepted(a)), ExpectedAnswer::Accepted),
        sent(dup, 3, Some(accepted(dup)), ExpectedAnswer::Accepted),
        sent(dup, 3, Some(accepted(dup)), ExpectedAnswer::Accepted),
        sent(
            poor,
            4,
            Some(rejected(poor, "insufficient_funds")),
            ExpectedAnswer::Rejected("insufficient_funds".into()),
        ),
        sent(
            conflict,
            5,
            Some(accepted(conflict)),
            ExpectedAnswer::Accepted,
        ),
        sent(
            conflict,
            6,
            Some(labelled(409, conflict, "txn_id_conflict")),
            ExpectedAnswer::Conflict,
        ),
        sent(bad, 7, Some(plain(400)), ExpectedAnswer::Invalid),
        sent(unknown, 8, Some(plain(404)), ExpectedAnswer::NotFound),
    ];
    let events = HashMap::from([
        (open, vec![kind("account_opened", None)]),
        (a, vec![kind("deposited", None)]),
        (dup, vec![kind("withdrawn", None)]),
        (
            poor,
            vec![kind("transaction_rejected", Some("insufficient_funds"))],
        ),
        (conflict, vec![kind("deposited", None)]),
    ]);
    assert_eq!(verify::outcomes(&commands, &events), vec![]);
}

#[test]
fn a_missing_or_doubled_outcome_is_a_finding() {
    let (a, b) = (Uuid::now_v7(), Uuid::now_v7());
    let commands = [
        sent(a, 1, Some(accepted(a)), ExpectedAnswer::Accepted),
        sent(b, 2, Some(accepted(b)), ExpectedAnswer::Accepted),
    ];
    let events = HashMap::from([(b, vec![kind("deposited", None), kind("deposited", None)])]);
    let found = verify::outcomes(&commands, &events);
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
    let commands = [sent(bad, 1, Some(plain(400)), ExpectedAnswer::Invalid)];
    let events = HashMap::from([(bad, vec![kind("deposited", None)])]);
    let found = verify::outcomes(&commands, &events);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].detail.contains("expected none"), "{found:?}");
}

#[test]
fn a_wrong_answer_is_a_finding() {
    let wrong = Uuid::now_v7();
    let commands = [sent(
        wrong,
        1,
        Some(accepted(wrong)),
        ExpectedAnswer::Conflict,
    )];
    let events = HashMap::from([(wrong, vec![kind("deposited", None)])]);
    let found = verify::outcomes(&commands, &events);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(
        found[0]
            .detail
            .contains("answered 200 accepted, expected 409"),
        "{found:?}"
    );
}

/// Rule: a `422` carries the model's reason, and its event the same one.
#[test]
fn a_422_whose_event_reason_differs_is_a_finding() {
    let t = Uuid::now_v7();
    let commands = [sent(
        t,
        1,
        Some(rejected(t, "insufficient_funds")),
        ExpectedAnswer::Rejected("insufficient_funds".into()),
    )];
    let events = HashMap::from([(
        t,
        vec![kind("transaction_rejected", Some("invalid_value_date"))],
    )]);
    let found = verify::outcomes(&commands, &events);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].detail.contains("invalid_value_date"), "{found:?}");
}

/// Rule: a `422` whose reason is not the model's is a finding, even with a matching event.
#[test]
fn a_422_with_another_reason_than_the_models_is_a_finding() {
    let t = Uuid::now_v7();
    let commands = [sent(
        t,
        1,
        Some(rejected(t, "invalid_value_date")),
        ExpectedAnswer::Rejected("insufficient_funds".into()),
    )];
    let events = HashMap::from([(
        t,
        vec![kind("transaction_rejected", Some("invalid_value_date"))],
    )]);
    let found = verify::outcomes(&commands, &events);
    assert_eq!(found.len(), 1, "{found:?}");
}

/// Rule: a `200` has a posting event, not a rejection.
#[test]
fn a_200_with_a_transaction_rejected_event_is_a_finding() {
    let t = Uuid::now_v7();
    let commands = [sent(t, 1, Some(accepted(t)), ExpectedAnswer::Accepted)];
    let events = HashMap::from([(
        t,
        vec![kind("transaction_rejected", Some("insufficient_funds"))],
    )]);
    let found = verify::outcomes(&commands, &events);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(
        found[0].detail.contains("transaction_rejected"),
        "{found:?}"
    );
}

/// Rule: the generated `409` copy shares its `txn_id` with its decided first copy; one event
/// between them is right.
#[test]
fn a_409_copy_and_its_decided_first_copy_with_one_event_give_none() {
    let t = Uuid::now_v7();
    let commands = [
        sent(t, 1, Some(accepted(t)), ExpectedAnswer::Accepted),
        sent(
            t,
            2,
            Some(labelled(409, t, "txn_id_conflict")),
            ExpectedAnswer::Conflict,
        ),
    ];
    let events = HashMap::from([(t, vec![kind("deposited", None)])]);
    assert_eq!(verify::outcomes(&commands, &events), vec![]);
}

/// Rule: `503 account_under_repair` records nothing.
#[test]
fn an_under_repair_answer_with_an_event_is_a_finding() {
    let t = Uuid::now_v7();
    let commands = [sent(
        t,
        1,
        Some(labelled(503, t, "account_under_repair")),
        ExpectedAnswer::UnderRepair,
    )];
    let events = HashMap::from([(t, vec![kind("deposited", None)])]);
    let found = verify::outcomes(&commands, &events);
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(unresolved(&found), 0);
}

/// Rule: a command whose last attempt got `unknown` (or nothing) is one `unresolved` finding,
/// whether its `txn_id` then has no event or one.
#[test]
fn a_command_unknown_at_its_last_attempt_is_exactly_one_unresolved() {
    for (last, events) in [
        (Some(labelled(503, Uuid::nil(), "unknown")), 0),
        (Some(labelled(503, Uuid::nil(), "unknown")), 1),
        (Some(labelled(500, Uuid::nil(), "unknown")), 1),
        (None, 0),
        (None, 1),
    ] {
        let t = Uuid::now_v7();
        let commands = [sent(t, 1, last.clone(), ExpectedAnswer::Accepted)];
        let seen = HashMap::from([(t, vec![kind("deposited", None); events])]);
        let found = verify::outcomes(&commands, &seen);
        assert_eq!(found.len(), 1, "{last:?} with {events}: {found:?}");
        assert_eq!(unresolved(&found), 1, "{found:?}");
        assert!(found[0].detail.contains(&t.to_string()), "{found:?}");
    }
}

/// An unresolved command with no event: the account's later commands are unpredictable, and V3
/// holds them only to their events and to the same final answer per (`txn_id`, body). One
/// `unresolved`, nothing else.
#[test]
fn an_unresolved_command_without_an_event_makes_the_accounts_later_commands_unpredictable() {
    let (deposit, withdrawal) = (Uuid::now_v7(), Uuid::now_v7());
    let later = Sent {
        unpredictable: true,
        // the model, never fed the deposit, predicted a rejection; the ledger booked it
        ..sent(
            withdrawal,
            2,
            Some(accepted(withdrawal)),
            ExpectedAnswer::Rejected("insufficient_funds".into()),
        )
    };
    let commands = [
        sent(
            deposit,
            1,
            Some(labelled(503, deposit, "unknown")),
            ExpectedAnswer::Accepted,
        ),
        later.clone(),
    ];
    let events = HashMap::from([(withdrawal, vec![kind("withdrawn", None)])]);
    let found = verify::outcomes(&commands, &events);
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(unresolved(&found), 1, "{found:?}");
    // its events are still checked
    let found = verify::outcomes(std::slice::from_ref(&later), &HashMap::new());
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].detail.contains("has 0"), "{found:?}");
}

/// The cohort's abandoned command: answered `503 account_under_repair` on F + 1, never resent,
/// no event.
#[test]
fn the_cohorts_abandoned_command_with_no_event_gives_none() {
    let t = Uuid::now_v7();
    let commands = [sent(
        t,
        1,
        Some(labelled(503, t, "account_under_repair")),
        ExpectedAnswer::UnderRepair,
    )];
    assert_eq!(verify::outcomes(&commands, &HashMap::new()), vec![]);
}

/// Rule: the same request gets the same final answer.
#[test]
fn two_final_answers_that_differ_for_one_txn_id_and_body_are_a_finding() {
    let t = Uuid::now_v7();
    let other = Reply::of(
        200,
        Some(
            &json!({ "txn_id": t, "status": "accepted", "booking_date": "2027-02-01",
                      "value_date": "2027-02-01", "version": 5 }),
        ),
    );
    let commands = [
        sent(t, 1, Some(accepted(t)), ExpectedAnswer::Accepted),
        sent(t, 1, Some(other), ExpectedAnswer::Accepted),
    ];
    let events = HashMap::from([(t, vec![kind("deposited", None)])]);
    let found = verify::outcomes(&commands, &events);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(
        found[0].detail.contains("another final answer"),
        "{found:?}"
    );
}

/// A resend follows only a `429`, a `5xx` or `503` `unknown`; `503 account_under_repair` and
/// every status the spec does not list (`202`, `3xx`, ...) are final, so V3 names them.
#[test]
fn which_answers_are_final() {
    let t = Uuid::nil();
    for r in [
        opened(t),
        accepted(t),
        rejected(t, "insufficient_funds"),
        labelled(409, t, "txn_id_conflict"),
        plain(400),
        plain(404),
        labelled(503, t, "account_under_repair"),
        plain(202),
        plain(204),
        plain(301),
        plain(100),
    ] {
        assert!(r.is_final(), "{r:?}");
    }
    for r in [
        labelled(503, t, "unknown"),
        labelled(500, t, "unknown"),
        plain(429),
        plain(502),
    ] {
        assert!(!r.is_final(), "{r:?}");
    }
    assert!(accepted(t).decided() && opened(t).decided());
    assert!(rejected(t, "x").decided());
    assert!(!labelled(409, t, "txn_id_conflict").decided());
}

/// V4's sample (spec: "a seeded 1% sample in `throughput`"): about the share asked, the same
/// for the same seed, another for another seed; a share of 1 is every account.
#[test]
fn the_postings_sample_is_seeded_and_about_its_share() {
    use harness::verify::Sample;
    let keys: Vec<uuid::Uuid> = (0..100_000u128)
        .map(|n| uuid::Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0000 | n))
        .collect();
    let one = Sample {
        seed: 20261232,
        share: 0.01,
    };
    let picked: Vec<&uuid::Uuid> = keys.iter().filter(|k| one.holds(**k)).collect();
    assert!((800..=1_200).contains(&picked.len()), "{}", picked.len());
    // deterministic
    let again: Vec<&uuid::Uuid> = keys.iter().filter(|k| one.holds(**k)).collect();
    assert_eq!(picked, again);
    // another seed, another sample
    let other = Sample { seed: 7, ..one };
    let theirs: Vec<&uuid::Uuid> = keys.iter().filter(|k| other.holds(**k)).collect();
    assert_ne!(picked, theirs);
    assert!(keys.iter().all(|k| Sample::all().holds(*k)));
}
