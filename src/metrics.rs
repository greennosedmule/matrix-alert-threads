//! Prometheus metrics, served at `/metrics`.

use prometheus::{Encoder, IntCounter, IntCounterVec, IntGauge, Opts, Registry, TextEncoder};

pub struct Metrics {
    registry: Registry,
    /// By outcome: `handled`, `ignored`, `rejected` (bad token or body),
    /// `failed` (Matrix or the store; Alertmanager will retry).
    pub notifications: IntCounterVec,
    pub sends: IntCounter,
    pub send_failures: IntCounter,
    pub open_episodes: IntGauge,
    /// By kind: `missing_thread`, `unseen_resolve`.
    pub reconcile_findings: IntCounterVec,
    pub reconcile_errors: IntCounter,
    /// By kind: an alert group's change (`acknowledged`, …) or
    /// `incident_declared`, `incident_resolved`.
    pub irm_relayed: IntCounterVec,
    pub irm_errors: IntCounter,
    pub last_webhook: IntGauge,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    pub fn new() -> Self {
        let registry = Registry::new();
        // Names and labels here are fixed strings, so construction and
        // registration cannot fail; a failure would be a typo caught by the
        // first test run.
        let counter = |name: &str, help: &str| {
            let c = IntCounter::new(name, help).expect("valid metric");
            registry
                .register(Box::new(c.clone()))
                .expect("unique metric");
            c
        };
        let counter_vec = |name: &str, help: &str, label: &str| {
            let c = IntCounterVec::new(Opts::new(name, help), &[label]).expect("valid metric");
            registry
                .register(Box::new(c.clone()))
                .expect("unique metric");
            c
        };
        let gauge = |name: &str, help: &str| {
            let g = IntGauge::new(name, help).expect("valid metric");
            registry
                .register(Box::new(g.clone()))
                .expect("unique metric");
            g
        };
        let m = Self {
            notifications: counter_vec(
                "matrix_alert_threads_notifications_total",
                "Webhook requests received, by outcome.",
                "outcome",
            ),
            sends: counter(
                "matrix_alert_threads_matrix_sends_total",
                "Messages sent to Matrix.",
            ),
            send_failures: counter(
                "matrix_alert_threads_matrix_send_failures_total",
                "Sends to Matrix that failed.",
            ),
            open_episodes: gauge(
                "matrix_alert_threads_open_episodes",
                "Alert-group episodes with an open thread.",
            ),
            reconcile_findings: counter_vec(
                "matrix_alert_threads_reconcile_findings_total",
                "Differences from Alertmanager's state that reconcile acted on, by kind.",
                "kind",
            ),
            reconcile_errors: counter(
                "matrix_alert_threads_reconcile_errors_total",
                "Reconcile passes that failed.",
            ),
            irm_relayed: counter_vec(
                "matrix_alert_threads_irm_relayed_total",
                "IRM changes posted to Matrix, by kind.",
                "kind",
            ),
            irm_errors: counter(
                "matrix_alert_threads_irm_errors_total",
                "IRM passes that failed.",
            ),
            last_webhook: gauge(
                "matrix_alert_threads_last_webhook_timestamp_seconds",
                "Unix time of the last authenticated webhook request.",
            ),
            registry,
        };
        // A labelled counter is absent until first used; create the series
        // so rate() works from the start and an alert on one is never
        // "no data".
        for outcome in ["handled", "ignored", "rejected", "failed"] {
            m.notifications.with_label_values(&[outcome]);
        }
        for kind in ["missing_thread", "unseen_resolve"] {
            m.reconcile_findings.with_label_values(&[kind]);
        }
        for kind in [
            "acknowledged",
            "unacknowledged",
            "silenced",
            "unsilenced",
            "resolved",
            "reopened",
            "incident_declared",
            "incident_resolved",
        ] {
            m.irm_relayed.with_label_values(&[kind]);
        }
        m
    }

    pub fn render(&self) -> String {
        let mut out = Vec::new();
        // Encoding to memory fails only on an invalid metric family, which
        // the fixed set above cannot produce.
        let _ = TextEncoder::new().encode(&self.registry.gather(), &mut out);
        String::from_utf8(out).unwrap_or_default()
    }
}
