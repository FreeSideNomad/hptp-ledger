//! Preflight (spec, "The Kafka broker configuration"): the checks contract 2 leaves to the
//! deployment, in two parts.
//!
//! - [`brokers`], before a run: each broker's `offsets.retention.minutes` (at least 43200),
//!   `unclean.leader.election.enable` false and `auto.create.topics.enable` false.
//! - [`topic`], once the topic exists: Debezium creates `events` with its first record, so the
//!   driver checks it after the run's first opening, before any other command. Replication
//!   factor 3 on every partition, `min.insync.replicas` 2, `cleanup.policy` delete,
//!   `retention.ms` 604800000, `segment.ms` 86400000, `message.timestamp.type` LogAppendTime,
//!   and no topic-level `unclean.leader.election.enable` true.
//!
//! On a cluster of fewer than three brokers the replication checks are not covered (the local
//! stack), and say so; a missing topic is "not created yet", not a difference.

use std::fmt;
use std::time::Duration;

use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, ResourceSpecifier};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::metadata::Metadata;

/// What contract 2 asks of the topic's replication.
pub const REPLICATION: usize = 3;
pub const MIN_ISR: &str = "2";
/// The least `offsets.retention.minutes`: 30 days.
pub const OFFSETS_RETENTION_MINUTES: i64 = 43200;

const TIMEOUT: Duration = Duration::from_secs(10);

/// One check's result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Passed,
    /// The value found.
    Differs(String),
    /// Why the check cannot be made here.
    NotCovered(String),
    /// The topic does not exist yet: checked at the run's first event.
    NotCreated,
}

/// A setting checked on a broker or the topic.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Item {
    /// `broker 1`, `topic events`.
    pub scope: String,
    pub setting: String,
    /// What is required, in words.
    pub expected: String,
    pub outcome: Outcome,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Report {
    pub items: Vec<Item>,
}

impl Report {
    /// Every difference, setting by setting: each stops a run.
    pub fn differences(&self) -> Vec<String> {
        self.items
            .iter()
            .filter_map(|i| match &i.outcome {
                Outcome::Differs(found) => Some(format!(
                    "{}: {} is {found}, not {}",
                    i.scope, i.setting, i.expected
                )),
                _ => None,
            })
            .collect()
    }

    /// As [`Report::differences`], each check not covered (fewer than three brokers) counted
    /// as one too: the deployed stack's reading.
    pub fn differences_strict(&self) -> Vec<String> {
        let mut d = self.differences();
        d.extend(self.items.iter().filter_map(|i| match &i.outcome {
            Outcome::NotCovered(why) => Some(format!(
                "{}: {} not covered ({why}), not {}",
                i.scope, i.setting, i.expected
            )),
            _ => None,
        }));
        d
    }

    pub fn extend(&mut self, other: Report) {
        self.items.extend(other.items);
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for i in &self.items {
            let what = match &i.outcome {
                Outcome::Passed => "ok".to_string(),
                Outcome::Differs(found) => format!("DIFFERS: {found}, not {}", i.expected),
                Outcome::NotCovered(why) => format!("not covered: {why}"),
                Outcome::NotCreated => "not created yet; checked at the run's first event".into(),
            };
            writeln!(f, "{} {}: {what}", i.scope, i.setting)?;
        }
        Ok(())
    }
}

fn admin(bootstrap: &str) -> Result<AdminClient<DefaultClientContext>, String> {
    ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .create()
        .map_err(|e| format!("Kafka's admin client: {e}"))
}

/// The cluster's brokers and topics (a blocking call: off the runtime's threads).
async fn metadata(bootstrap: &str) -> Result<Metadata, String> {
    let bootstrap = bootstrap.to_string();
    tokio::task::spawn_blocking(move || {
        let c: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &bootstrap)
            .create()
            .map_err(|e| format!("Kafka's client: {e}"))?;
        c.fetch_metadata(None, TIMEOUT)
            .map_err(|e| format!("Kafka's metadata: {e}"))
    })
    .await
    .map_err(|e| e.to_string())?
}

/// The settings of one resource, by name.
async fn configs(
    admin: &AdminClient<DefaultClientContext>,
    resource: ResourceSpecifier<'_>,
) -> Result<Vec<(String, Option<String>)>, String> {
    let r = admin
        .describe_configs(
            [&resource],
            &AdminOptions::new().request_timeout(Some(TIMEOUT)),
        )
        .await
        .map_err(|e| format!("describe_configs {resource:?}: {e}"))?;
    let one = r
        .into_iter()
        .next()
        .ok_or_else(|| format!("describe_configs {resource:?}: no answer"))?
        .map_err(|e| format!("describe_configs {resource:?}: {e}"))?;
    Ok(one.entries.into_iter().map(|e| (e.name, e.value)).collect())
}

fn value<'a>(entries: &'a [(String, Option<String>)], name: &str) -> Option<&'a str> {
    entries
        .iter()
        .find(|(n, _)| n == name)
        .and_then(|(_, v)| v.as_deref())
}

fn equals(scope: &str, entries: &[(String, Option<String>)], setting: &str, want: &str) -> Item {
    let found = value(entries, setting);
    Item {
        scope: scope.into(),
        setting: setting.into(),
        expected: want.into(),
        outcome: if found == Some(want) {
            Outcome::Passed
        } else {
            Outcome::Differs(found.unwrap_or("unset").into())
        },
    }
}

/// Each broker's settings.
pub async fn brokers(bootstrap: &str) -> Result<Report, String> {
    let admin = admin(bootstrap)?;
    let meta = metadata(bootstrap).await?;
    let mut ids: Vec<i32> = meta.brokers().iter().map(|b| b.id()).collect();
    ids.sort_unstable();
    if ids.is_empty() {
        return Err("Kafka's metadata names no broker".into());
    }
    let mut report = Report::default();
    for id in ids {
        let entries = configs(&admin, ResourceSpecifier::Broker(id)).await?;
        let scope = format!("broker {id}");
        let retention = value(&entries, "offsets.retention.minutes");
        report.items.push(Item {
            scope: scope.clone(),
            setting: "offsets.retention.minutes".into(),
            expected: format!("at least {OFFSETS_RETENTION_MINUTES}"),
            outcome: match retention.and_then(|v| v.parse::<i64>().ok()) {
                Some(n) if n >= OFFSETS_RETENTION_MINUTES => Outcome::Passed,
                _ => Outcome::Differs(retention.unwrap_or("unset").into()),
            },
        });
        report.items.push(equals(
            &scope,
            &entries,
            "unclean.leader.election.enable",
            "false",
        ));
        report.items.push(equals(
            &scope,
            &entries,
            "auto.create.topics.enable",
            "false",
        ));
    }
    Ok(report)
}

/// The topic's settings; one `NotCreated` item when it does not exist.
pub async fn topic(bootstrap: &str, name: &str) -> Result<Report, String> {
    let admin = admin(bootstrap)?;
    let meta = metadata(bootstrap).await?;
    let scope = format!("topic {name}");
    let Some(t) = meta
        .topics()
        .iter()
        .find(|t| t.name() == name && !t.partitions().is_empty())
    else {
        return Ok(Report {
            items: vec![Item {
                scope,
                setting: "existence".into(),
                expected: "created by the connector".into(),
                outcome: Outcome::NotCreated,
            }],
        });
    };
    let brokers = meta.brokers().len();
    let entries = configs(&admin, ResourceSpecifier::Topic(name)).await?;
    let mut items = Vec::new();
    let few = format!("{brokers} broker(s), fewer than {REPLICATION}");
    // replication factor 3 on every partition
    let short: Vec<String> = t
        .partitions()
        .iter()
        .filter(|p| p.replicas().len() != REPLICATION)
        .map(|p| format!("partition {} has {}", p.id(), p.replicas().len()))
        .collect();
    items.push(Item {
        scope: scope.clone(),
        setting: "replication factor".into(),
        expected: format!("{REPLICATION} on every partition"),
        outcome: if brokers < REPLICATION {
            Outcome::NotCovered(few.clone())
        } else if short.is_empty() {
            Outcome::Passed
        } else {
            Outcome::Differs(short.join(", "))
        },
    });
    let isr = equals(&scope, &entries, "min.insync.replicas", MIN_ISR);
    items.push(if brokers < REPLICATION {
        Item {
            outcome: Outcome::NotCovered(few),
            ..isr
        }
    } else {
        isr
    });
    for (setting, want) in [
        ("cleanup.policy", "delete"),
        ("retention.ms", "604800000"),
        ("segment.ms", "86400000"),
        ("message.timestamp.type", "LogAppendTime"),
    ] {
        items.push(equals(&scope, &entries, setting, want));
    }
    // no topic-level override set to true (the broker's own value is the broker part's)
    let unclean = value(&entries, "unclean.leader.election.enable");
    items.push(Item {
        scope,
        setting: "unclean.leader.election.enable".into(),
        expected: "not true".into(),
        outcome: if unclean == Some("true") {
            Outcome::Differs("true".into())
        } else {
            Outcome::Passed
        },
    });
    Ok(Report { items })
}
