# smoke-2026-12-09

A recording (`bun run record`, format in `ui/README.md`, "Recordings") of the UI driving the
deployed stack at hptp-ledger 94694f5, harness = plan 10 ce57557 (with e034d7e, 67acdb7), on
2026-12-09. The session: a smoke run started from the UI, a `stopped` run (`20261209T195102Z-smoke`,
stopped from the UI), a stack reset from the UI (`POST /stack/reset`, then polling `GET /stack`
until done), a `passed` run with 4 workers (`20261209T195255Z-smoke`), History (`GET /runs`,
results of seven earlier runs, two of them `failed`), and the metrics stream and Prometheus
answers of all of it. Every harness answer is a 2xx (the recording has no error bodies).

Trimmed from 21 MB to about 1.3 MB; still a coherent, replayable session with every route and
every response shape:

- `harness.jsonl`: a polled `GET` answer identical to the previous one for the same path was
  dropped (replay serves the latest answer at or before the clock, so replay is unchanged);
  every `POST`, every `GET /stack` change, every results and every distinct status is kept.
  The profile paths were rewritten from the recorder's checkout to `/srv/hptp-ledger/...`.
- `stream.jsonl`: the stopped run's stream is whole; the passed 4-worker run keeps every 7th
  snapshot and its last; the first run (`20261209T194455Z-smoke`) keeps every 60th and its last.
  Each run ends with its `ended` event. Replay spacing between snapshots is therefore longer
  than in the live run.
- `prom.jsonl`: per query kind, every 40th answer and the last; every distinct query string is
  kept at least once (the run-length windows `[Ns]` vary).
- `findings` were empty in every run, so the Finding shape is not exercised by this recording.
