import { useEffect, useState, type ReactNode } from "react";
import { harness } from "../../api/harness";
import type {
  ApiStages, ProfileReport, Quantile, Section, StageRow, StepStage,
} from "../../api/types";
import { DASH, fmt, fmtBytes } from "../live/format";

// The Profile view (profiling spec, "The UI"): the report's tables as `GET /runs/{id}/profile`
// serves them. Every section is shown; one that was not taken says why.

const pct = (n: number | null | undefined) => (n === null || n === undefined ? DASH : `${(n * 100).toFixed(1)}%`);
const q = (x: Quantile | null | undefined): number | null => (x === null || x === undefined ? null : typeof x === "number" ? x : x.above);
const ms = (s: number | null | undefined) => (s === null || s === undefined ? DASH : `${Number((s * 1000).toFixed(2))} ms`);
const msv = (v: number | null | undefined) => (v === null || v === undefined ? DASH : `${Number(v.toFixed(2))} ms`);
const qms = (x: Quantile | null | undefined) => (x === null || x === undefined ? DASH : typeof x === "number" ? ms(x) : `> ${ms(x.above)}`);
const num = (n: number | null | undefined, d = 2) => (n === null || n === undefined ? DASH : Number(n.toFixed(d)).toLocaleString("en-US"));
const when = (t: number) => new Date(t).toISOString().slice(11, 19);

function Table({ head, rows, label }: { head: string[]; rows: ReactNode[][]; label?: string }) {
  return (
    <table className="ptable" aria-label={label}>
      <thead><tr>{head.map((h) => <th key={h}>{h}</th>)}</tr></thead>
      <tbody>{rows.map((r, i) => <tr key={i}>{r.map((c, j) => <td key={j}>{c}</td>)}</tr>)}</tbody>
    </table>
  );
}

/** A link to one of the run's report files, opened in a new tab (the harness serves it
 *  sandboxed: a flame graph carries JavaScript). */
const FileLink = ({ runId, name }: { runId: string; name: string }) => (
  <a href={harness.fileUrl(runId, name)} target="_blank" rel="noopener noreferrer">{name}</a>
);

/** A named part of the report; `of` is a Section whose `off` reason is shown in place of the body. */
function Part<T>({ name, of, children }: { name: string; of?: Section<T>; children: (t: T) => ReactNode }) {
  return (
    <section className="card pview" role="region" aria-label={name}>
      <h2>{name}</h2>
      {of === undefined ? null : "taken" in of ? children(of.taken) : <p className="mono-muted">off: {of.off}</p>}
    </section>
  );
}
const Plain = ({ name, children }: { name: string; children: ReactNode }) => (
  <section className="card pview" role="region" aria-label={name}><h2>{name}</h2>{children}</section>
);

const stageRows = (rows: StageRow[]): ReactNode[][] => rows.map((r) => [
  r.stage, num(r.count, 0), num(r.mean_s === null ? null : r.mean_s * 1000), qms(r.p50_s), qms(r.p99_s), pct(r.share),
]);
const STAGE_HEAD = ["stage", "count", "mean ms", "p50", "p99", "share"];
const stepText = (s: StepStage[] | undefined) => (s ?? []).map((x) => `${x.stage} ${x.share === null || x.share === undefined ? ms(x.mean_s) : pct(x.share)}`).join(", ");

function ApiPart({ r }: { r: ProfileReport }) {
  const a = r.api;
  return (
    <Part name="Api" of={a.stages}>
      {(s: ApiStages) => (
        <>
          <p className="mono-muted">round trips per command {num(s.round_trips_per_command)}</p>
          <h3>all replicas</h3>
          <Table head={STAGE_HEAD} rows={stageRows(s.all)} label="api stages" />
          {s.replicas.map((x) => (
            <details key={x.instance}><summary>{x.instance} ({x.host ?? DASH}) · {num(x.requests, 0)} requests</summary>
              <Table head={STAGE_HEAD} rows={stageRows(x.stages)} />
            </details>
          ))}
          <h3>statements, server side</h3>
          {"taken" in a.statements
            ? <Table head={["statement", "calls", "plan ms", "exec ms"]} label="api statements"
                rows={a.statements.taken.map((x) => [x.name, num(x.calls, 0), num(x.server_plan_ms_mean, 3), num(x.server_exec_ms_mean, 3)])} />
            : <p className="mono-muted">off: {a.statements.off}</p>}
          <h3>residual</h3>
          <p>client {msv(a.residual.client_ms_per_statement)} per statement, server {msv(a.residual.server_ms_per_statement)}, residual {msv(a.residual.residual_ms)}</p>
          <p className="mono-muted">{a.residual.why_not ?? a.residual.label}</p>
          <p>accept: harness {msv(a.accept.harness_mean_ms)}, request {msv(a.accept.request_mean_ms)}, difference {msv(a.accept.minus_request_ms)}</p>
          {"taken" in a.spread
            ? <p>spread over {a.spread.taken.replicas} replicas: {Object.entries(a.spread.taken.shares).map(([k, v]) => `${k} ${pct(v)}`).join(", ")}
                {a.spread.taken.valid_for_q2 ? "" : ` · not valid for Q2: ${a.spread.taken.why_invalid ?? ""}`}</p>
            : <p className="mono-muted">spread off: {a.spread.off}</p>}
          {"taken" in a.backend_active_share
            ? <p>backend active share: {Object.entries(a.backend_active_share.taken).map(([k, v]) => `${k} ${pct(v)}`).join(", ")}</p>
            : <p className="mono-muted">backend active share off: {a.backend_active_share.off}</p>}
          {a.notes.map((n) => <p key={n} className="mono-muted">{n}</p>)}
        </>
      )}
    </Part>
  );
}

export function ProfileView({ report: r }: { report: ProfileReport }) {
  const st = r.settings;
  return (
    <div className="profile">
      <Plain name="Window and settings">
        <p>run {r.run_id} · {r.window.kind} window {when(r.window.from_ms)}–{when(r.window.to_ms)} ({r.window.seconds} s){r.window.note ? ` · ${r.window.note}` : ""}</p>
        <p>prometheus {r.prometheus.on ? `on · ${fmt(r.prometheus.series?.hptp)} hptp series of ${fmt(r.prometheus.series?.all)}` : `off: ${r.prometheus.why_off ?? ""}`}</p>
        <p>api_replicas {st.api_replicas} · api_db_connections {st.api_db_connections} · prepared_statements {st.prepared_statements ? "on" : "off"}</p>
        <p>wait sampler {st.sampler.on ? `on at ${st.sampler.hz} Hz, ${st.sampler.samples} samples` : "off"} · auto_explain {st.auto_explain.on ? `on at ${st.auto_explain.log_min_duration_ms} ms, rate ${st.auto_explain.sample_rate}` : "off"} · track_planning {st.track_planning ? "on" : "off"}</p>
        {r.build_failed ? <p role="alert">the full report could not be built: {r.build_failed}</p> : null}
      </Plain>
      <Plain name="Summary">{r.summary.length ? <ul>{r.summary.map((s) => <li key={s}>{s}</li>)}</ul> : <p className="mono-muted">nothing to summarise</p>}</Plain>
      <Plain name="Checks">
        {r.checks.length ? <ul>{r.checks.map((c) => <li key={c.name}>{c.ok === null ? "–" : c.ok ? "✓" : "✗"} {c.name}: {c.detail}</li>)}</ul> : <p className="mono-muted">no checks</p>}
      </Plain>

      <Part name="Posting steps by process" of={r.workers}>
        {(cs) => cs.map((c) => {
          const workers = c.workers ?? [];
          // a report from before batch intake has the per-command workers' outer stages
          const old = c.postings === undefined && c.handle_count !== undefined;
          const outer = c.over_depth.some((d) => (d.outer ?? []).length > 0);
          return (
          <div key={c.instance}>
            <h3>{c.instance} ({c.host ?? DASH}) · {!old
              ? <>{num(c.postings, 0)} postings, {num(c.inner_s, 1)} s in posting steps</>
              : workers.length === 0
              ? "no workers on this mechanism: the inner stages are the api's"
              : <>handle {num(c.handle_count, 0)} commands, inner stages cover {pct(c.inner_coverage)}, JSON decode {pct(c.decode_remainder)}</>}</h3>
            {workers.map((w) => (
              <Table key={w.worker} label={`worker ${w.worker}`} head={[`worker ${w.worker}`, "count", "mean ms", "p50", "p99", "share of wall"]}
                rows={[...stageRows(w.stages), ["unaccounted", "", "", "", "", pct(w.unaccounted)],
                  ...(w.queue_wait ? [["queue_wait", num(w.queue_wait.count, 0), num(w.queue_wait.mean_s === null ? null : w.queue_wait.mean_s * 1000), qms(w.queue_wait.p50_s), qms(w.queue_wait.p99_s), "not wall time"]] : [])]} />
            ))}
            <Table head={["posting step", ...STAGE_HEAD.slice(1)]} rows={stageRows(c.inner)} label="inner stages" />
            {c.over_depth.length > 0 && (
              <Table head={["until", "queue depth", ...(outer ? ["outer shares"] : []), "step means"]} label="over queue depth"
                rows={c.over_depth.map((d) => [when(d.t * 1000), fmt(d.depth), ...(outer ? [stepText(d.outer)] : []), stepText(d.inner)])} />
            )}
          </div>
          );
        })}
      </Part>
      <Part name="Worker round trips" of={r.worker_round_trips}>
        {(w) => (
          <>
            <p>{num(w.commands, 0)} commands · {num(w.total_per_command)} statements per command in all · {num(w.workers.per_command)} the workers only</p>
            <p>{Object.entries(w.workers.found).map(([k, v]) => `${k} ${fmt(v)}`).join(", ")}{w.workers.missing.length ? ` · not found: ${w.workers.missing.join(", ")}` : ""}</p>
            <p className="mono-muted">sweep: {num(w.sweep_rolls, 0)} rolls, {num(w.sweep_catch_ups, 0)} catch-ups</p>
          </>
        )}
      </Part>
      <ApiPart r={r} />
      <Part name="Event legs" of={r.legs.consumers}>
        {(cs) => (
          <>
            <Table head={["consumer", "leg", "count", "mean ms", "p50", "p99"]}
              rows={cs.flatMap((c) => [
                ...c.legs.map((l) => [c.consumer, l.stage, num(l.count, 0), num(l.mean_s === null ? null : l.mean_s * 1000), qms(l.p50_s), qms(l.p99_s)]),
                [c.consumer, "sum of means / accept_to_applied", "", `${num(c.sum_of_means_s === null ? null : c.sum_of_means_s * 1000)} / ${num(c.accept_to_applied_mean_s === null ? null : c.accept_to_applied_mean_s * 1000)}`, "", ""],
              ])} />
            {"taken" in r.legs.observer
              ? <p>observer: {r.legs.observer.taken.legs.map((l) => `${l.stage} ${msv(l.mean_ms)}`).join(", ")} · sum {msv(r.legs.observer.taken.sum_of_means_ms)} of {msv(r.legs.observer.taken.accept_to_applied_mean_ms)}</p>
              : <p className="mono-muted">observer off: {r.legs.observer.off}</p>}
            {"taken" in r.legs.split
              ? <p>ledger_to_kafka {ms(r.legs.split.taken.ledger_to_kafka_mean_s)} = ledger {ms(r.legs.split.taken.ledger_part_s)} + debezium and produce {ms(r.legs.split.taken.debezium_and_produce_s)}{r.legs.split.taken.estimate ? " (estimate)" : ""}</p>
              : <p className="mono-muted">split off: {r.legs.split.off}</p>}
          </>
        )}
      </Part>
      <Plain name="Drain">
        <p className="mono-muted">timeline</p>
        <pre>{JSON.stringify(r.drain.timeline, null, 1)}</pre>
        <p className="mono-muted">completion per consumer</p>
        <pre>{JSON.stringify(r.drain.per_consumer, null, 1)}</pre>
        {"taken" in r.drain.rates
          ? <Table head={["consumer", "events", "seconds", "events/s"]} label="consume rates" rows={r.drain.rates.taken.map((x) => [x.consumer, num(x.events, 0), num(x.seconds, 0), num(x.per_s)])} />
          : <p className="mono-muted">rates off: {r.drain.rates.off}</p>}
        {"taken" in r.drain.stages
          ? r.drain.stages.taken.map((c) => <Table key={c.consumer} head={[`${c.consumer} (drain)`, ...STAGE_HEAD.slice(1)]} rows={stageRows(c.stages)} />)
          : <p className="mono-muted">stages off: {r.drain.stages.off}</p>}
      </Plain>
      <Part name="Consumers" of={r.consumers}>
        {(cs) => cs.map((c) => (
          <div key={c.consumer}>
            <Table head={[c.consumer, ...STAGE_HEAD.slice(1)]} rows={stageRows(c.stages)} label={`${c.consumer} stages`} />
            {c.mongo_calls_per_event !== null || c.document_bytes_mean !== null
              ? <p className="mono-muted">{num(c.mongo_calls_per_event)} mongo round trips per event · document {fmtBytes(c.document_bytes_mean)}</p> : null}
            {Object.keys(c.gauges).length ? <p className="mono-muted">{Object.entries(c.gauges).map(([k, v]) => `${k} ${num(v)}`).join(" · ")}</p> : null}
          </div>
        ))}
      </Part>
      <Part name="Read store over the run" of={r.readstore_over_run}>
        {(steps) => (
          <Table head={["until", "events", "cost per event ms", "mongo calls / event", "document"]}
            rows={steps.map((s) => [when(s.t * 1000), num(s.events, 0), num(s.cost_per_event_s === null ? null : s.cost_per_event_s * 1000), num(s.mongo_calls_per_event), fmtBytes(s.document_bytes_mean)])} />
        )}
      </Part>
      <Part name="Database waits" of={r.db_waits}>
        {(gs) => gs.map((g) => (
          <div key={g.name}>
            <h3>{g.name} · {num(g.samples, 0)} samples</h3>
            <Table head={["state", "wait event", "share"]} rows={g.rows.map((x) => [x.state ?? DASH, x.wait_event_type === null ? "on CPU / none" : `${x.wait_event_type}/${x.wait_event ?? ""}`, pct(x.share)])} />
          </div>
        ))}
      </Part>
      <Part name="Top statements" of={r.statements}>
        {(ss) => (
          <Table head={["statement", "calls", "total ms", "mean ms", "plan ms", "share"]}
            rows={ss.map((s) => [<code key="q">{s.query.replace(/\s+/g, " ").slice(0, 120)}</code>, num(s.calls, 0), num(s.total_exec_ms, 0), num(s.mean_exec_ms, 3), num(s.total_plan_ms, 0), pct(s.share)])} />
        )}
      </Part>
      <Part name="Slow plans" of={r.slow_plans}>
        {(ps) => (
          <>
            {ps.length > 0 && (
              <p>every plan logged: <FileLink runId={r.run_id} name="auto_explain.log" /></p>
            )}
            {ps.map((p, i) => (
              <details key={i} id={`plan-${i}`}>
                <summary>{p.query.replace(/\s+/g, " ").slice(0, 100)} · {p.samples} samples, mean {msv(p.duration_ms_mean)}, max {msv(p.duration_ms_max)} · queue depth {fmt(p.depth_min)}–{fmt(p.depth_max)}</summary>
                <pre>{p.plan}</pre>
              </details>
            ))}
          </>
        )}
      </Part>
      <Part name="Containers" of={r.containers}>
        {(cs) => (
          <Table head={["container", "samples", "cpu mean %", "cpu peak %", "mem mean", "mem peak"]}
            rows={cs.map((c) => [c.name, num(c.samples, 0), num(c.cpu_mean_percent, 1), num(c.cpu_peak_percent, 1), fmtBytes(c.mem_mean_bytes), fmtBytes(c.mem_peak_bytes)])} />
        )}
      </Part>
      <Part name="Flame graphs" of={r.flames}>
        {(fs) => (
          <ul>
            {fs.map((f) => (
              <li key={`${f.role}${f.host ?? ""}`}>
                {f.role}{f.host ? ` (${f.host})` : ""}: {f.status === "taken" ? (f.file ? <FileLink runId={r.run_id} name={f.file} /> : "taken") : `${f.status}${f.why ? ` — ${f.why}` : ""}`}
              </li>
            ))}
          </ul>
        )}
      </Part>
      <Plain name="Harness">
        <p>accept mean {msv(r.harness.accept_mean_ms)} · max queue depth {fmt(r.harness.max_queue_depth)}</p>
      </Plain>
      <Plain name="Notes">{r.notes.length ? <ul>{r.notes.map((n) => <li key={n}>{n}</li>)}</ul> : <p className="mono-muted">no notes</p>}</Plain>
    </div>
  );
}

/** Fetches and shows the profile of one run. */
export function Profile({ runId }: { runId: string }) {
  const [state, setState] = useState<{ id: string; report?: ProfileReport; error?: string }>({ id: "" });
  useEffect(() => {
    let live = true;
    harness.profile(runId).then(
      (report) => { if (live) setState({ id: runId, report }); },
      (e) => { if (live) setState({ id: runId, error: e instanceof Error ? e.message : String(e) }); },
    );
    return () => { live = false; };
  }, [runId]);
  if (state.id !== runId) return <p className="mono-muted" role="status">loading the profile of {runId}</p>;
  if (state.error !== undefined || !state.report) return <p role="alert" style={{ color: "var(--text-magenta)" }}>no profile for {runId}: {state.error}</p>;
  return <ProfileView report={state.report} />;
}
