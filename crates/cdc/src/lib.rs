//! Publishing the ledger's outbox to Kafka with Debezium (plan 5; contract 2). The connector
//! registration is `deploy/debezium/ledger-outbox.json`, posted unchanged to Kafka Connect's
//! `POST /connectors`; its `${env:…}` values are read on the Connect worker by
//! `EnvVarConfigProvider`. This crate holds it as a constant and tests it against Debezium.

/// The connector registration, as deployed.
pub const CONNECTOR: &str = include_str!("../../../deploy/debezium/ledger-outbox.json");

/// The environment variables the registration reads on the Kafka Connect worker. Production
/// sets replication to 3 and the minimum in-sync replicas to 2 (contract 2).
pub const CONNECTOR_ENV: [&str; 8] = [
    "LEDGER_DB_HOST",
    "LEDGER_DB_PORT",
    "LEDGER_DB_USER",
    "LEDGER_DB_PASSWORD",
    "LEDGER_DB_NAME",
    "LEDGER_EVENTS_PARTITIONS",
    "LEDGER_EVENTS_REPLICATION",
    "LEDGER_EVENTS_MIN_ISR",
];

/// The registration, parsed.
pub fn connector() -> serde_json::Value {
    serde_json::from_str(CONNECTOR).expect("the registration is JSON")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every `${env:…}` the registration reads is listed, and nothing else.
    #[test]
    fn the_registration_reads_exactly_its_listed_environment() {
        let mut used: Vec<&str> = CONNECTOR
            .split("${env:")
            .skip(1)
            .map(|s| &s[..s.find('}').unwrap()])
            .collect();
        used.sort();
        let mut listed = CONNECTOR_ENV.to_vec();
        listed.sort();
        assert_eq!(used, listed);
        assert_eq!(connector()["name"], "ledger-outbox");
    }
}
