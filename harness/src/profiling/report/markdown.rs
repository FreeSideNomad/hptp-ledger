//! `profile.md`: the report as readable tables, section by section. A section that is off says
//! so and why; none is left empty.

use std::fmt::Write;

use super::sections::StageRow;
use super::{Report, Section, quantile_text};

/// `1234567.8` as `1,234,568`.
pub fn thousands(x: f64) -> String {
    let n = x.round() as i64;
    let digits = n.unsigned_abs().to_string();
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    if n < 0 { format!("-{out}") } else { out }
}

/// Seconds in a readable unit: µs, ms or s.
pub fn secs(s: f64) -> String {
    let a = s.abs();
    if a < 0.001 {
        format!("{:.0} µs", s * 1e6)
    } else if a < 1.0 {
        format!("{:.2} ms", s * 1e3)
    } else {
        format!("{s:.2} s")
    }
}

fn pct(x: Option<f64>) -> String {
    x.map_or("–".into(), |x| format!("{:.1}%", x * 100.0))
}

fn opt<T: std::fmt::Display>(x: Option<T>) -> String {
    x.map_or("–".into(), |x| x.to_string())
}

fn stage_table(out: &mut String, rows: &[StageRow]) {
    out.push_str("| stage | count | mean | p50 | p99 | share |\n|---|---:|---:|---:|---:|---:|\n");
    for r in rows {
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} | {} | {} |",
            r.stage,
            thousands(r.count),
            r.mean_s.map_or("–".into(), secs),
            quantile_text(r.p50_s),
            quantile_text(r.p99_s),
            pct(r.share)
        );
    }
    out.push('\n');
}

/// `Some(data)` to render, or the off line written.
fn section<'a, T>(out: &mut String, s: &'a Section<T>) -> Option<&'a T> {
    match s {
        Section::Taken(t) => Some(t),
        Section::Off(why) => {
            let _ = writeln!(out, "_Off: {why}._\n");
            None
        }
    }
}

fn calls_text(c: &crate::profiling::report::Calls) -> String {
    format!(
        "{} ({} calls{})",
        c.per_command.map_or("–".into(), |x| format!("{x:.2}")),
        c.calls,
        if c.missing.is_empty() {
            String::new()
        } else {
            format!(
                "; not among the top statements, so not counted: {}",
                c.missing.join(", ")
            )
        }
    )
}

/// The workers' round trips per command, or why not known.
fn worker_trips(r: &Report) -> String {
    match &r.worker_round_trips {
        Section::Taken(w) => format!(
            "worker-only statements per command (4 of the posting transaction's 9) {} over {} \
             commands; workers + sweep (statements the sweep's catch-up also runs, nothing \
             subtracted) {}; all 9 together {:.2} per command; beside the sweep's {} rolls in \
             {} passes (the whole run)",
            calls_text(&w.workers),
            thousands(w.commands),
            calls_text(&w.with_sweep),
            w.total_per_command,
            opt(w.sweep_rolls.map(thousands)),
            opt(w.sweep_catch_ups.map(thousands))
        ),
        Section::Off(why) => format!("not known ({why})"),
    }
}

/// Unix ms as an RFC 3339 time.
fn stamp(ms: i64) -> String {
    jiff::Timestamp::from_millisecond(ms)
        .map(|t| t.to_string())
        .unwrap_or_else(|_| ms.to_string())
}

/// Each consumer's completion, recon's check objects after their sources, and the consumer
/// that finished last (Q3).
fn render_per_consumer(o: &mut String, pc: &serde_json::Value, from_ms: Option<i64>) {
    if !pc.is_object() {
        o.push_str("_Off: no consumer completion (the run reached no drain)._\n\n");
        return;
    }
    let after = |ms: i64| {
        from_ms
            .map(|f| format!(" (+{:.1} s)", (ms - f) as f64 / 1000.0))
            .unwrap_or_default()
    };
    let before: Vec<&str> = pc["before_drain_start"]
        .as_array()
        .map(|l| l.iter().filter_map(|x| x.as_str()).collect())
        .unwrap_or_default();
    // a completion seen at the drain's first poll happened before the drain started
    let when = |c: &str, v: Option<i64>| match v {
        None => "not complete".to_string(),
        Some(ms) if before.contains(&c) => format!(
            "before drain start (complete at its first poll, {})",
            stamp(ms)
        ),
        Some(ms) => format!("{}{}", stamp(ms), after(ms)),
    };
    o.push_str("Each consumer's completion:\n\n");
    for c in ["gl", "readstore", "archiver"] {
        let _ = writeln!(o, "- {c}: {}", when(c, pc[c].as_i64()));
    }
    let recon = pc["recon"]["completed_ms"].as_i64();
    let _ = writeln!(o, "- recon (day-end reports): {}", when("recon", recon));
    if let Some(checks) = pc["recon"]["checks"].as_object() {
        for (source, t) in checks {
            let _ = writeln!(
                o,
                "- recon's {source} checks: {} after {source} completed",
                t["after_source_ms"]
                    .as_i64()
                    .map_or("–".into(), |ms| format!("{:.1} s", ms as f64 / 1000.0))
            );
        }
    }
    let last: Vec<&str> = pc["last"]
        .as_array()
        .map(|l| l.iter().filter_map(|x| x.as_str()).collect())
        .unwrap_or_default();
    let _ = writeln!(
        o,
        "\n**Finished last:** {}\n",
        if last.is_empty() && before.len() == 4 {
            "not known (every consumer was complete before the drain started)".to_string()
        } else if last.is_empty() {
            "not known (a consumer did not finish)".to_string()
        } else {
            last.join(", ")
        }
    );
}

pub fn render(r: &Report) -> String {
    let mut o = String::new();
    let _ = writeln!(o, "# Profile of run {}\n", r.run_id);
    let _ = writeln!(
        o,
        "State: {}{}\n",
        r.state.as_str().unwrap_or("unknown"),
        r.error
            .as_str()
            .map(|e| format!(" (error: {e})"))
            .unwrap_or_default()
    );
    if let Some(why) = &r.build_failed {
        let _ = writeln!(
            o,
            "**The full report could not be built** ({why}): Prometheus's sections are left \
             out; the database, harness and observer sections stay.\n"
        );
    }
    let w = &r.window;
    let _ = writeln!(
        o,
        "Window: {:?}, {} s (Unix ms {} to {}){}\n",
        w.kind,
        w.seconds,
        w.from_ms,
        w.to_ms,
        w.note
            .as_ref()
            .map(|n| format!("; {n}"))
            .unwrap_or_default()
    );
    if r.prometheus.on {
        let s = r.prometheus.series;
        let _ = writeln!(
            o,
            "Prometheus: on; series at the window's end: {} hptp_*, {} in all\n",
            opt(s.and_then(|s| s.hptp).map(thousands)),
            opt(s.and_then(|s| s.all).map(thousands))
        );
    } else {
        let _ = writeln!(
            o,
            "**Prometheus was off** ({}): the stage sections are off; the database, harness and \
             observer sections stay.\n",
            r.prometheus.why_off.as_deref().unwrap_or("no answer")
        );
    }

    let s = &r.settings;
    o.push_str("## Settings\n\n");
    let _ = writeln!(
        o,
        "- parts taken: {}; off: {}",
        s.parts.taken.join(", "),
        s.parts.off.join(", ")
    );
    let _ = writeln!(
        o,
        "- wait sampler: {} at {} Hz, {} samples",
        if s.sampler.on { "on" } else { "off" },
        s.sampler.hz,
        s.sampler.samples
    );
    let _ = writeln!(
        o,
        "- auto_explain: {}, log_min_duration {} ms, sample_rate {}, log_analyze {}, log_timing \
         {}, log_nested_statements {}",
        if s.auto_explain.on { "on" } else { "off" },
        s.auto_explain.log_min_duration_ms,
        s.auto_explain.sample_rate,
        s.auto_explain.log_analyze,
        s.auto_explain.log_timing,
        s.auto_explain.log_nested_statements
    );
    let _ = writeln!(
        o,
        "- track_planning: {}; API_REPLICAS {}, API_DB_CONNECTIONS {}, PREPARED_STATEMENTS {}\n",
        s.track_planning,
        s.api_replicas,
        s.api_db_connections,
        if s.prepared_statements { "on" } else { "off" }
    );

    o.push_str("## Where the time went\n\n");
    for l in &r.summary {
        let _ = writeln!(o, "- {l}");
    }
    o.push_str("\n## Checks\n\n| check | result | detail |\n|---|---|---|\n");
    for c in &r.checks {
        let ok = match c.ok {
            Some(true) => "pass",
            Some(false) => "FAIL",
            None => "n/a",
        };
        let _ = writeln!(o, "| {} | {ok} | {} |", c.name, c.detail);
    }

    o.push_str("\n## Workers (Q1)\n\n");
    let _ = writeln!(o, "Round trips per command: {}\n", worker_trips(r));
    if let Some(cs) = section(&mut o, &r.workers) {
        for c in cs {
            let _ = writeln!(
                o,
                "### Container {}{}\n",
                c.instance,
                c.host
                    .as_ref()
                    .map(|h| format!(" (host {h})"))
                    .unwrap_or_default()
            );
            for wk in &c.workers {
                let _ = writeln!(
                    o,
                    "Worker {}: wall {} s, unaccounted {}{}\n",
                    wk.worker,
                    wk.wall_s,
                    pct(Some(wk.unaccounted)),
                    wk.queue_wait
                        .as_ref()
                        .map(|q| format!(
                            "; queue_wait mean {}, p99 {}",
                            q.mean_s.map_or("–".into(), secs),
                            quantile_text(q.p99_s)
                        ))
                        .unwrap_or_default()
                );
                stage_table(&mut o, &wk.stages);
            }
            if c.workers.is_empty() {
                let _ = writeln!(
                    o,
                    "Inner stages, recorded by the api ({}, so no handle to share them of):\n",
                    super::NO_WORKERS
                );
            } else {
                let _ = writeln!(
                    o,
                    "Inner stages (share of handle; they cover {}, decode and the rest {}):\n",
                    pct(c.inner_coverage),
                    pct(c.decode_remainder)
                );
            }
            stage_table(&mut o, &c.inner);
            if !c.over_depth.is_empty() {
                o.push_str("Against queue depth, 10 s steps (outer share / mean):\n\n| t | depth | stages |\n|---|---:|---|\n");
                for st in &c.over_depth {
                    let stages: Vec<String> =
                        st.outer
                            .iter()
                            .map(|x| {
                                format!(
                                    "{} {} / {}",
                                    x.stage,
                                    pct(x.share),
                                    x.mean_s.map_or("–".into(), secs)
                                )
                            })
                            .chain(st.inner.iter().map(|x| {
                                format!("{} {}", x.stage, x.mean_s.map_or("–".into(), secs))
                            }))
                            .collect();
                    let _ = writeln!(
                        o,
                        "| {} | {} | {} |",
                        st.t,
                        opt(st.depth),
                        stages.join(", ")
                    );
                }
                o.push('\n');
            }
        }
    }

    o.push_str("## api (Q2)\n\n");
    let a = &r.api;
    if let Some(st) = section(&mut o, &a.stages) {
        o.push_str("All replicas (share of request):\n\n");
        stage_table(&mut o, &st.all);
        let _ = writeln!(
            o,
            "Round trips per command: api {} per submission; {}\n",
            st.round_trips_per_command
                .map_or("–".into(), |x| format!("{x:.2}")),
            worker_trips(r)
        );
        for rep in &st.replicas {
            let _ = writeln!(
                o,
                "Replica {}{}: {} requests\n",
                rep.instance,
                rep.host
                    .as_ref()
                    .map(|h| format!(" (host {h})"))
                    .unwrap_or_default(),
                thousands(rep.requests)
            );
            stage_table(&mut o, &rep.stages);
        }
    }
    o.push_str("### Statements, server side\n\n");
    if let Some(sts) = section(&mut o, &a.statements) {
        o.push_str("| statement | calls | plan mean | exec mean |\n|---|---:|---:|---:|\n");
        for s in sts {
            let _ = writeln!(
                o,
                "| {} | {} | {:.3} ms | {:.3} ms |",
                s.name, s.calls, s.server_plan_ms_mean, s.server_exec_ms_mean
            );
        }
        o.push('\n');
    }
    let res = &a.residual;
    let _ = writeln!(
        o,
        "Residual per statement: {} ({}). Client {} ms, server {} ms.{}\n",
        res.residual_ms.map_or("–".into(), |x| format!("{x:.3} ms")),
        res.label,
        opt(res.client_ms_per_statement.map(|x| format!("{x:.3}"))),
        opt(res.server_ms_per_statement.map(|x| format!("{x:.3}"))),
        res.why_not
            .as_ref()
            .map(|w| format!(" Not known: {w}."))
            .unwrap_or_default()
    );
    let ac = &a.accept;
    let _ = writeln!(
        o,
        "Harness accept latency mean {} ms − api request mean {} ms = {} ms (the network and \
         the api's accept queue)\n",
        opt(ac.harness_mean_ms.map(|x| format!("{x:.2}"))),
        opt(ac.request_mean_ms.map(|x| format!("{x:.2}"))),
        opt(ac.minus_request_ms.map(|x| format!("{x:.2}")))
    );
    o.push_str("### Replicas' spread\n\n");
    if let Some(sp) = section(&mut o, &a.spread) {
        for (i, share) in &sp.shares {
            let _ = writeln!(o, "- {i}: {}", pct(Some(*share)));
        }
        let _ = writeln!(
            o,
            "\n{}\n",
            if sp.valid_for_q2 {
                format!("Valid for Q2 ({} replica(s)).", sp.replicas)
            } else {
                format!(
                    "**Invalid for Q2**: {}.",
                    sp.why_invalid.as_deref().unwrap_or("")
                )
            }
        );
    }
    o.push_str("### api connections' active share\n\n");
    if let Some(m) = section(&mut o, &a.backend_active_share) {
        for (n, s) in m {
            let _ = writeln!(o, "- {n}: {}", pct(Some(*s)));
        }
        o.push('\n');
    }
    for n in &a.notes {
        let _ = writeln!(o, "- note: {n}");
    }

    o.push_str("\n## Event legs and the drain (Q3)\n\n");
    if let Some(cs) = section(&mut o, &r.legs.consumers) {
        for c in cs {
            let _ = writeln!(
                o,
                "{}: legs' means add up to {}, accept_to_applied mean {} (gap {})\n",
                c.consumer,
                c.sum_of_means_s.map_or("–".into(), secs),
                c.accept_to_applied_mean_s.map_or("–".into(), secs),
                pct(c.gap)
            );
            stage_table(&mut o, &c.legs);
        }
    }
    o.push_str("### The observer's legs\n\n");
    if let Some(ob) = section(&mut o, &r.legs.observer) {
        o.push_str("Events the observer read while the window was open.\n\n");
        o.push_str("| leg | count | mean | p50 | p99 |\n|---|---:|---:|---:|---:|\n");
        for l in &ob.legs {
            let _ = writeln!(
                o,
                "| {} | {} | {:.2} ms | {:.2} ms | {:.2} ms |",
                l.stage, l.count, l.mean_ms, l.p50_ms, l.p99_ms
            );
        }
        let _ = writeln!(o, "\nGap of the means: {}\n", pct(ob.gap));
    }
    o.push_str("### ledger_to_kafka split (an estimate)\n\n");
    if let Some(sp) = section(&mut o, &r.legs.split) {
        let _ = writeln!(
            o,
            "Estimate (commands against events): ledger_to_kafka {} = the ledger's part {} + \
             Debezium and the produce {}; Debezium MilliSecondsBehindSource mean {} ms, max {} \
             ms\n",
            secs(sp.ledger_to_kafka_mean_s),
            secs(sp.ledger_part_s),
            secs(sp.debezium_and_produce_s),
            opt(sp.debezium_behind_ms_mean.map(|x| format!("{x:.0}"))),
            opt(sp.debezium_behind_ms_max.map(|x| format!("{x:.0}")))
        );
    }
    o.push_str("### The drain\n\n");
    match r.drain.timeline.as_array() {
        Some(t) if !t.is_empty() => {
            let first = t[0]["at_ms"].as_i64().unwrap_or(0);
            for e in t {
                let at = e["at_ms"].as_i64().unwrap_or(0);
                let _ = writeln!(
                    o,
                    "- {} at {} (+{:.1} s)",
                    e["event"].as_str().unwrap_or(""),
                    stamp(at),
                    (at - first) as f64 / 1000.0
                );
            }
            o.push('\n');
        }
        _ => o.push_str("_Off: the run reached no drain._\n\n"),
    }
    render_per_consumer(&mut o, &r.drain.per_consumer, r.drain.from_ms);
    o.push_str("Consume rates over the drain:\n\n");
    if let Some(rs) = section(&mut o, &r.drain.rates) {
        for c in rs {
            let _ = writeln!(
                o,
                "- {}: {} events in {} s, {:.1}/s",
                c.consumer,
                thousands(c.events),
                c.seconds,
                c.per_s
            );
        }
        o.push('\n');
    }
    o.push_str("Stages over the drain:\n\n");
    if let Some(cs) = section(&mut o, &r.drain.stages) {
        for c in cs {
            let _ = writeln!(o, "{}:\n", c.consumer);
            stage_table(&mut o, &c.stages);
        }
    }

    o.push_str("## Consumers' and sweep's stages\n\n");
    if let Some(cs) = section(&mut o, &r.consumers) {
        for c in cs {
            let _ = writeln!(o, "### {}\n", c.consumer);
            stage_table(&mut o, &c.stages);
            for (g, v) in &c.gauges {
                let _ = writeln!(o, "- {g}: at most {v}");
            }
            if let Some(x) = c.mongo_calls_per_event {
                let _ = writeln!(o, "- MongoDB round trips per event: {x:.2}");
            }
            if let Some(x) = c.document_bytes_mean {
                let _ = writeln!(o, "- mean document size: {} bytes", thousands(x));
            }
            o.push('\n');
        }
    }

    o.push_str("## The read store over the run\n\n");
    if let Some(steps) = section(&mut o, &r.readstore_over_run) {
        o.push_str("| t | events | cost per event | mongo calls/event | document bytes |\n|---|---:|---:|---:|---:|\n");
        for s in steps {
            let _ = writeln!(
                o,
                "| {} | {} | {} | {} | {} |",
                s.t,
                thousands(s.events),
                s.cost_per_event_s.map_or("–".into(), secs),
                opt(s.mongo_calls_per_event.map(|x| format!("{x:.2}"))),
                opt(s.document_bytes_mean.map(thousands))
            );
        }
        o.push('\n');
    }

    o.push_str("## Database waits\n\n");
    if let Some(gs) = section(&mut o, &r.db_waits) {
        for g in gs {
            let _ = writeln!(
                o,
                "{}{} ({} samples):",
                g.name,
                if g.instances.is_empty() {
                    String::new()
                } else {
                    format!(" [{}]", g.instances.join(", "))
                },
                g.samples
            );
            for row in &g.rows {
                let _ = writeln!(
                    o,
                    "- {} {}/{}: {}",
                    row.state.as_deref().unwrap_or("–"),
                    row.wait_event_type.as_deref().unwrap_or("CPU"),
                    row.wait_event.as_deref().unwrap_or("–"),
                    pct(Some(row.share))
                );
            }
            o.push('\n');
        }
    }

    o.push_str("## Top statements\n\n");
    if let Some(st) = section(&mut o, &r.statements) {
        o.push_str("| calls | total ms | mean ms | plan ms | share | query |\n|---:|---:|---:|---:|---:|---|\n");
        for s in st {
            let q: String = s.query.split_whitespace().collect::<Vec<_>>().join(" ");
            let _ = writeln!(
                o,
                "| {} | {:.1} | {:.3} | {:.1} | {} | `{}` |",
                s.calls,
                s.total_exec_ms,
                s.mean_exec_ms,
                s.total_plan_ms,
                pct(Some(s.share)),
                q.chars().take(120).collect::<String>().replace('|', "\\|")
            );
        }
        o.push('\n');
    }

    o.push_str("## Slow plans (auto_explain)\n\n");
    if let Some(ps) = section(&mut o, &r.slow_plans) {
        for p in ps {
            let _ = writeln!(
                o,
                "`{}`: {} samples, mean {:.2} ms, max {:.2} ms, queue depth {}–{}\n\n```\n{}\n```\n",
                p.query,
                p.samples,
                p.duration_ms_mean,
                p.duration_ms_max,
                opt(p.depth_min),
                opt(p.depth_max),
                p.plan
            );
        }
    }

    o.push_str("## Containers (docker stats)\n\n");
    if let Some(cs) = section(&mut o, &r.containers) {
        o.push_str("| container | CPU mean | CPU peak | memory mean | memory peak |\n|---|---:|---:|---:|---:|\n");
        for c in cs {
            let _ = writeln!(
                o,
                "| {} | {:.0}% | {:.0}% | {} MiB | {} MiB |",
                c.name,
                c.cpu_mean_percent,
                c.cpu_peak_percent,
                c.mem_mean_bytes / (1024 * 1024),
                c.mem_peak_bytes / (1024 * 1024)
            );
        }
        o.push('\n');
    }

    o.push_str("## Flame graphs\n\n");
    if let Some(fs) = section(&mut o, &r.flames) {
        for f in fs {
            let what = match (&f.file, &f.outcome) {
                (Some(file), _) => format!("[{file}]({file})"),
                (None, crate::profiling::flame::Outcome::Off(w)) => format!("off: {w}"),
                (None, crate::profiling::flame::Outcome::Failed(w)) => format!("failed: {w}"),
                (None, _) => "–".into(),
            };
            let _ = writeln!(o, "- {}: {what}", f.role);
        }
        o.push('\n');
    }

    o.push_str("## Harness\n\n");
    let _ = writeln!(
        o,
        "Accept latency (client side, the whole run): mean {} ms, p50 {} ms, p99 {} ms; most \
         queue depth {}\n",
        opt(r.harness.accept_mean_ms.map(|x| format!("{x:.2}"))),
        r.harness.accept["p50"],
        r.harness.accept["p99"],
        opt(r.harness.max_queue_depth)
    );
    if !r.notes.is_empty() {
        o.push_str("## Notes\n\n");
        for n in &r.notes {
            let _ = writeln!(o, "- {n}");
        }
    }
    o
}
