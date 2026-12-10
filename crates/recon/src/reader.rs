//! The one task that reads the ledger (contract 3, "Load"): one read at a time, repairs first,
//! while the runner keeps reading Kafka.
use crate::profile::{self, Depth};
use jiff::civil::Date;
use ledger::LedgerError;
use ledger::repair::AccountSnapshot;
use std::collections::VecDeque;
use std::time::Duration;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::Instant;
use tokio_postgres::Client;
use transaction_rules::AccountType;

/// The `application_name` of the reader's connection, recon's only one to the ledger (the
/// profiling spec's list).
pub const APPLICATION_NAME: &str = "recon-reader";

/// The settings of the reader's connection to `url`, named [`APPLICATION_NAME`].
pub fn connection(url: &str) -> Result<tokio_postgres::Config, tokio_postgres::Error> {
    let mut config: tokio_postgres::Config = url.parse()?;
    config.application_name(APPLICATION_NAME);
    Ok(config)
}

/// Why an account is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Purpose {
    Repair,
    /// For the report of `day` of `transit`.
    Day {
        transit: i32,
        day: Date,
    },
    /// For a late arrival on `day` of `transit`.
    Late {
        transit: i32,
        day: Date,
    },
}

#[derive(Debug, Clone)]
pub struct Read {
    pub account_id: i64,
    pub from: Date,
    /// Tried in turn: the first the ledger accepts (contract 3 refuses another product).
    pub products: Vec<AccountType>,
    pub purpose: Purpose,
    /// Not before this instant: a lagging snapshot's pause.
    pub not_before: Option<Instant>,
    /// Reads of this repair so far.
    pub reads: u32,
}

#[derive(Debug)]
pub struct Answer {
    pub read: Read,
    /// `Err`: every product was refused (`LedgerError::Engine`), or another non-database error.
    pub result: Result<Option<AccountSnapshot>, String>,
}

/// Start the reader on `repair_url` (the read-only role). `depth` counts the reads sent and
/// not yet taken: the runner raises it for each it sends, the reader lowers it for each it
/// takes.
pub fn spawn(
    repair_url: String,
    depth: Depth,
) -> (UnboundedSender<Read>, UnboundedReceiver<Answer>) {
    let (tx, mut rx) = unbounded_channel::<Read>();
    let (atx, arx) = unbounded_channel();
    tokio::spawn(async move {
        let mut client: Option<Client> = None;
        let mut repairs: VecDeque<Read> = VecDeque::new();
        let mut days: VecDeque<Read> = VecDeque::new();
        loop {
            while let Ok(r) = rx.try_recv() {
                queue(&mut repairs, &mut days, r);
            }
            let now = Instant::now();
            let next = pick(&mut repairs, now).or_else(|| pick(&mut days, now));
            let Some(read) = next else {
                let wake = repairs
                    .iter()
                    .chain(days.iter())
                    .filter_map(|r| r.not_before)
                    .min();
                let got = match wake {
                    Some(w) => tokio::time::timeout_at(w, rx.recv()).await.ok().flatten(),
                    None => match rx.recv().await {
                        Some(r) => Some(r),
                        None => return,
                    },
                };
                if let Some(r) = got {
                    queue(&mut repairs, &mut days, r);
                }
                continue;
            };
            depth.down();
            let started = std::time::Instant::now();
            let result = read_once(&repair_url, &mut client, &read).await;
            profile::stage("ledger_read", started.elapsed());
            if atx.send(Answer { read, result }).is_err() {
                return;
            }
        }
    });
    (tx, arx)
}

fn queue(repairs: &mut VecDeque<Read>, days: &mut VecDeque<Read>, r: Read) {
    match r.purpose {
        Purpose::Repair => repairs.push_back(r),
        _ => days.push_back(r),
    }
}

fn pick(q: &mut VecDeque<Read>, now: Instant) -> Option<Read> {
    let i = q
        .iter()
        .position(|r| r.not_before.is_none_or(|t| t <= now))?;
    q.remove(i)
}

/// One read, retried with backoff while the database fails.
async fn read_once(
    url: &str,
    client: &mut Option<Client>,
    read: &Read,
) -> Result<Option<AccountSnapshot>, String> {
    let mut pause = Duration::from_millis(100);
    loop {
        if client.as_ref().is_none_or(|c| c.is_closed()) {
            let connected = match connection(url) {
                Ok(config) => ledger::db::connect_with(&config).await,
                Err(e) => Err(e),
            };
            match connected {
                Ok(c) => *client = Some(c),
                Err(e) => {
                    tracing::warn!("ledger connection: {e}");
                    tokio::time::sleep(pause).await;
                    pause = (pause * 2).min(Duration::from_secs(10));
                    continue;
                }
            }
        }
        let c = client.as_mut().expect("connected");
        let mut refused = Vec::new();
        let mut db_failed = false;
        for p in &read.products {
            match ledger::repair::read_account(c, p, read.account_id, read.from).await {
                Ok(s) => return Ok(s),
                Err(LedgerError::Engine(m)) => refused.push(m),
                Err(LedgerError::Db(e)) => {
                    tracing::warn!(account_id = read.account_id, "ledger read: {e}");
                    db_failed = true;
                    break;
                }
                Err(e) => return Err(e.to_string()),
            }
        }
        if !db_failed {
            tracing::error!(
                account_id = read.account_id,
                ?refused,
                "every product refused"
            );
            return Err(refused.join("; "));
        }
        *client = None;
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(Duration::from_secs(10));
    }
}
