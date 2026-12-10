//! `auto_explain`'s slow plans (profiling spec, "Slow statement plans"): read from the postgres
//! container's log (`docker logs --timestamps --since <window start>`), `auto_explain` entries
//! only ([`entries`]), then grouped into distinct plans by statement and plan shape, each with
//! the run's queue depth at the times it was logged ([`distinct`]).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// One `auto_explain` entry of the log.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Entry {
    /// When Docker received the entry's first line, in Unix milliseconds.
    pub at_ms: i64,
    pub duration_ms: f64,
    /// `Query Text:`, its lines joined.
    pub query: String,
    /// The plan's lines.
    pub plan: String,
}

/// The `docker logs --timestamps` prefix: the line, and when it was received.
fn split_stamp(line: &str) -> (Option<i64>, &str) {
    match line.split_once(' ') {
        Some((stamp, rest)) => match stamp.parse::<jiff::Timestamp>() {
            Ok(t) => (Some(t.as_millisecond()), rest),
            Err(_) => (None, line),
        },
        None => (None, line),
    }
}

/// `duration: 7.123 ms  plan:` in a log line: the duration.
fn header(line: &str) -> Option<f64> {
    let (_, after) = line.split_once("duration: ")?;
    let (ms, rest) = after.split_once(" ms")?;
    rest.trim_start().starts_with("plan:").then_some(())?;
    ms.trim().parse().ok()
}

/// A plan node's line, as `auto_explain` (`log_analyze` on) writes it.
fn plan_line(l: &str) -> bool {
    l.contains("(cost=") || l.contains("(actual ")
}

/// The `auto_explain` entries of `log` (the postgres container's `docker logs --timestamps`,
/// standard output and error together). Every other line is left out.
pub fn entries(log: &str) -> Vec<Entry> {
    let mut out: Vec<Entry> = vec![];
    // the entry being read, and whether its plan has started
    let mut open: Option<(Entry, bool)> = None;
    for raw in log.lines() {
        let (at, line) = split_stamp(raw);
        if let Some(duration_ms) = header(line) {
            out.extend(open.take().map(|(e, _)| e));
            open = Some((
                Entry {
                    at_ms: at.unwrap_or(0),
                    duration_ms,
                    query: String::new(),
                    plan: String::new(),
                },
                false,
            ));
            continue;
        }
        let continued = line.starts_with('\t') || line.starts_with("  ");
        let Some((e, in_plan)) = open.as_mut().filter(|_| continued) else {
            out.extend(open.take().map(|(e, _)| e));
            continue;
        };
        let text = line.trim_start_matches('\t');
        if let Some(q) = text.trim_start().strip_prefix("Query Text:") {
            e.query = q.trim().to_string();
        } else if !*in_plan && !plan_line(text) && e.plan.is_empty() {
            // the query's further lines
            if !e.query.is_empty() {
                e.query.push(' ');
            }
            e.query.push_str(text.trim());
        } else {
            *in_plan = true;
            if !e.plan.is_empty() {
                e.plan.push('\n');
            }
            e.plan.push_str(text);
        }
    }
    out.extend(open.map(|(e, _)| e));
    out
}

/// The plan's shape: its lines without the figures (costs, rows, times, numbers).
pub fn shape(plan: &str) -> String {
    plan.lines()
        .map(|l| {
            let mut s = String::new();
            let mut depth = 0;
            let mut group = String::new();
            for c in l.chars() {
                match c {
                    '(' => {
                        depth += 1;
                        if depth == 1 {
                            group.clear();
                        }
                        group.push(c);
                    }
                    ')' if depth > 0 => {
                        group.push(c);
                        depth -= 1;
                        if depth == 0 && !(group.contains("cost=") || group.contains("actual ")) {
                            s.push_str(&group);
                        }
                    }
                    _ if depth > 0 => group.push(c),
                    _ => s.push(c),
                }
            }
            s.chars()
                .map(|c| if c.is_ascii_digit() { '#' } else { c })
                .collect::<String>()
                .trim_end()
                .to_string()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// A distinct plan of a statement over the run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SlowPlan {
    pub query: String,
    /// The first sample's plan, figures included.
    pub plan: String,
    pub samples: u64,
    pub duration_ms_mean: f64,
    pub duration_ms_max: f64,
    pub first_at_ms: i64,
    pub last_at_ms: i64,
    /// The command queue's depth (the harness's samples) at the samples' times: least and
    /// most; `None` when none was sampled near them.
    pub depth_min: Option<i64>,
    pub depth_max: Option<i64>,
}

/// The depth sampled at the second of `at_ms`, or the last one before it within 10 s.
fn depth_at(depth_per_s: &BTreeMap<i64, i64>, at_ms: i64) -> Option<i64> {
    let s = at_ms.div_euclid(1000);
    depth_per_s.range(s - 10..=s).next_back().map(|(_, d)| *d)
}

/// The distinct plans of `entries`, by statement and plan shape, most samples first, each with
/// the queue's depth at its samples (`depth_per_s`: Unix second to depth).
pub fn distinct(entries: &[Entry], depth_per_s: &BTreeMap<i64, i64>) -> Vec<SlowPlan> {
    let mut by: BTreeMap<(String, String), SlowPlan> = BTreeMap::new();
    for e in entries {
        let query = e.query.split_whitespace().collect::<Vec<_>>().join(" ");
        let depth = depth_at(depth_per_s, e.at_ms);
        let p = by
            .entry((query.clone(), shape(&e.plan)))
            .or_insert_with(|| SlowPlan {
                query,
                plan: e.plan.clone(),
                samples: 0,
                duration_ms_mean: 0.0,
                duration_ms_max: 0.0,
                first_at_ms: e.at_ms,
                last_at_ms: e.at_ms,
                depth_min: None,
                depth_max: None,
            });
        p.duration_ms_mean =
            (p.duration_ms_mean * p.samples as f64 + e.duration_ms) / (p.samples + 1) as f64;
        p.samples += 1;
        p.duration_ms_max = p.duration_ms_max.max(e.duration_ms);
        p.first_at_ms = p.first_at_ms.min(e.at_ms);
        p.last_at_ms = p.last_at_ms.max(e.at_ms);
        if let Some(d) = depth {
            p.depth_min = Some(p.depth_min.map_or(d, |m| m.min(d)));
            p.depth_max = Some(p.depth_max.map_or(d, |m| m.max(d)));
        }
    }
    let mut out: Vec<SlowPlan> = by.into_values().collect();
    out.sort_by(|a, b| {
        b.samples
            .cmp(&a.samples)
            .then(a.first_at_ms.cmp(&b.first_at_ms))
    });
    out
}

/// `entries` as log text again (`auto_explain.log` in the run's folder).
pub fn to_log(entries: &[Entry]) -> String {
    let mut s = String::new();
    for e in entries {
        let at = jiff::Timestamp::from_millisecond(e.at_ms)
            .map(|t| t.to_string())
            .unwrap_or_else(|_| e.at_ms.to_string());
        s.push_str(&format!(
            "{at} duration: {:.3} ms\nQuery Text: {}\n{}\n\n",
            e.duration_ms, e.query, e.plan
        ));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOG: &str = "\
2027-01-01T10:00:00.100000000Z 2027-01-01 10:00:00.100 UTC [80] LOG:  checkpoint starting: time
2027-01-01T10:00:01.000000000Z 2027-01-01 10:00:01.000 UTC [91] LOG:  duration: 7.500 ms  plan:
2027-01-01T10:00:01.000000000Z \tQuery Text: SELECT * FROM pgmq.read_grouped_head($1, $2,
2027-01-01T10:00:01.000000000Z \t  $3)
2027-01-01T10:00:01.000000000Z \tFunction Scan on read_grouped_head  (cost=0.25..10.25 rows=1000 width=8) (actual rows=1 loops=1)
2027-01-01T10:00:01.000000000Z \t  ->  Limit  (cost=0.00..1.00 rows=1 width=8) (actual rows=1 loops=1)
2027-01-01T10:00:01.100000000Z 2027-01-01 10:00:01.100 UTC [92] LOG:  statement: SELECT 1
2027-01-01T10:00:05.000000000Z 2027-01-01 10:00:05.000 UTC [91] LOG:  duration: 26.000 ms  plan:
2027-01-01T10:00:05.000000000Z \tQuery Text: SELECT * FROM pgmq.read_grouped_head($1, $2, $3)
2027-01-01T10:00:05.000000000Z \tFunction Scan on read_grouped_head  (cost=0.25..10.25 rows=1000 width=8) (actual rows=4 loops=1)
2027-01-01T10:00:05.000000000Z \t  ->  Limit  (cost=0.00..1.00 rows=1 width=8) (actual rows=4 loops=1)
2027-01-01T10:00:06.000000000Z 2027-01-01 10:00:06.000 UTC [93] LOG:  duration: 5.100 ms  plan:
2027-01-01T10:00:06.000000000Z \tQuery Text: SELECT command FROM command_outcome WHERE txn_id = $1
2027-01-01T10:00:06.000000000Z \tIndex Scan using command_outcome_pkey on command_outcome  (cost=0.29..8.30 rows=1 width=32) (actual rows=0 loops=1)
2027-01-01T10:00:06.000000000Z \t  Index Cond: (txn_id = $1)
";

    #[test]
    fn only_auto_explain_entries_are_read() {
        let e = entries(LOG);
        assert_eq!(e.len(), 3, "{e:#?}");
        assert_eq!(e[0].duration_ms, 7.5);
        assert_eq!(e[0].at_ms, 1_798_797_601_000);
        assert_eq!(
            e[0].query,
            "SELECT * FROM pgmq.read_grouped_head($1, $2, $3)"
        );
        assert!(e[0].plan.starts_with("Function Scan"), "{}", e[0].plan);
        assert_eq!(e[0].plan.lines().count(), 2);
        assert_eq!(e[2].plan.lines().count(), 2, "{}", e[2].plan);
        assert!(!to_log(&e).contains("checkpoint"));
    }

    #[test]
    fn plans_are_grouped_by_statement_and_shape_with_the_depth_at_the_time() {
        let e = entries(LOG);
        let depth: BTreeMap<i64, i64> = [(1_798_797_600, 1_000), (1_798_797_605, 78_000)].into();
        let d = distinct(&e, &depth);
        assert_eq!(d.len(), 2, "{d:#?}");
        let read = &d[0];
        assert_eq!(read.samples, 2);
        assert_eq!(read.duration_ms_max, 26.0);
        assert!((read.duration_ms_mean - 16.75).abs() < 1e-9);
        assert_eq!(
            (read.depth_min, read.depth_max),
            (Some(1_000), Some(78_000))
        );
        assert_eq!(
            shape(&read.plan),
            "Function Scan on read_grouped_head\n  ->  Limit"
        );
    }
}
