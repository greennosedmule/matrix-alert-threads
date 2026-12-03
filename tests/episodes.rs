//! The state machine against sequences of synthetic notifications.

use matrix_alert_threads::episodes::{
    Action, DUPLICATE_WINDOW_SECS, Episode, Ignored, Notification, Outcome, Reply, reason_agrees,
    step,
};
use serde_json::{Value, json};

const T0: i64 = 1_767_261_600; // 2026-01-01T10:00:00Z

fn alert(fp: &str, status: &str, starts: &str) -> Value {
    json!({
        "status": status,
        "labels": {"alertname": "HighLatency", "namespace": "shop", "pod": fp},
        "annotations": {"summary": "p99 latency above 2s"},
        "startsAt": starts,
        "endsAt": if status == "resolved" { "2026-01-01T10:14:00Z" } else { "0001-01-01T00:00:00Z" },
        "generatorURL": "https://prometheus.example.com/graph",
        "fingerprint": fp,
    })
}

fn firing(fp: &str) -> Value {
    alert(fp, "firing", "2026-01-01T10:00:00Z")
}

fn resolved(fp: &str) -> Value {
    alert(fp, "resolved", "2026-01-01T10:00:00Z")
}

fn notification(status: &str, alerts: Vec<Value>) -> Notification {
    serde_json::from_value(json!({
        "version": "4",
        "groupKey": "{}:{alertname=\"HighLatency\", namespace=\"shop\"}",
        "truncatedAlerts": 0,
        "status": status,
        "receiver": "pager",
        "groupLabels": {"alertname": "HighLatency", "namespace": "shop"},
        "commonLabels": {"alertname": "HighLatency", "namespace": "shop"},
        "commonAnnotations": {"summary": "p99 latency above 2s"},
        "externalURL": "https://alertmanager.example.com",
        "alerts": alerts,
    }))
    .unwrap()
}

fn update(outcome: Outcome) -> (Episode, Vec<Action>) {
    match outcome {
        Outcome::Update { episode, actions } => (episode, actions),
        Outcome::Ignored(why) => panic!("expected an update, got Ignored({why:?})"),
    }
}

fn opened() -> Episode {
    update(step(None, &notification("firing", vec![firing("a")]), T0)).0
}

fn set(fps: &[&str]) -> std::collections::BTreeSet<String> {
    fps.iter().map(|s| s.to_string()).collect()
}

#[test]
fn first_firing_opens_an_episode_and_posts_the_root() {
    let (ep, actions) = update(step(None, &notification("firing", vec![firing("a")]), T0));
    assert_eq!(actions, vec![Action::PostRoot]);
    assert!(ep.is_open());
    assert_eq!(ep.opened_at, T0);
    assert_eq!(ep.firing, set(&["a"]));
    assert_eq!(ep.receiver, "pager");
    assert_eq!(ep.group_labels["namespace"], "shop");
}

#[test]
fn new_fingerprints_post_a_join_and_edit_the_root() {
    let ep = opened();
    let n = notification("firing", vec![firing("a"), firing("b"), firing("c")]);
    let (ep, actions) = update(step(Some(&ep), &n, T0 + 300));
    assert_eq!(
        actions,
        vec![
            Action::Reply(Reply::Joined(vec!["b".into(), "c".into()])),
            Action::EditRoot
        ]
    );
    assert_eq!(ep.firing, set(&["a", "b", "c"]));
    assert_eq!(ep.last_seen, T0 + 300);
}

#[test]
fn partial_resolve_posts_and_edits_and_keeps_the_episode_open() {
    let ep = opened();
    let n = notification("firing", vec![firing("a"), firing("b")]);
    let (ep, _) = update(step(Some(&ep), &n, T0 + 300));
    let n = notification("firing", vec![resolved("a"), firing("b")]);
    let (ep, actions) = update(step(Some(&ep), &n, T0 + 600));
    assert_eq!(
        actions,
        vec![
            Action::Reply(Reply::PartlyResolved(vec!["a".into()])),
            Action::EditRoot
        ]
    );
    assert!(ep.is_open());
    assert_eq!(ep.firing, set(&["b"]));
    assert_eq!(ep.resolved, set(&["a"]));
}

#[test]
fn join_and_partial_resolve_in_one_notification_post_both() {
    let ep = opened();
    let n = notification("firing", vec![resolved("a"), firing("b")]);
    let (ep, actions) = update(step(Some(&ep), &n, T0 + 300));
    assert_eq!(
        actions,
        vec![
            Action::Reply(Reply::Joined(vec!["b".into()])),
            Action::Reply(Reply::PartlyResolved(vec!["a".into()])),
            Action::EditRoot
        ]
    );
    assert_eq!(ep.firing, set(&["b"]));
}

#[test]
fn repeat_only_edits_the_root() {
    let ep = opened();
    let n = notification("firing", vec![firing("a")]);
    let (ep, actions) = update(step(Some(&ep), &n, T0 + 4 * 3600));
    assert_eq!(actions, vec![Action::EditRoot]);
    assert_eq!(ep.last_seen, T0 + 4 * 3600);
}

#[test]
fn duplicate_delivery_is_ignored() {
    let ep = opened();
    let n = notification("firing", vec![firing("a")]);
    assert_eq!(
        step(Some(&ep), &n, T0 + 2),
        Outcome::Ignored(Ignored::Duplicate)
    );
    // Once the window has passed the same payload is a repeat.
    let (_, actions) = update(step(Some(&ep), &n, T0 + DUPLICATE_WINDOW_SECS));
    assert_eq!(actions, vec![Action::EditRoot]);
}

#[test]
fn duplicate_of_a_join_is_ignored_once_the_join_is_stored() {
    let ep = opened();
    let n = notification("firing", vec![firing("a"), firing("b")]);
    let (ep, _) = update(step(Some(&ep), &n, T0 + 300));
    assert_eq!(
        step(Some(&ep), &n, T0 + 301),
        Outcome::Ignored(Ignored::Duplicate)
    );
}

#[test]
fn resolve_closes_the_episode() {
    let ep = opened();
    let n = notification("resolved", vec![resolved("a")]);
    let (ep, actions) = update(step(Some(&ep), &n, T0 + 840));
    assert_eq!(
        actions,
        vec![Action::Reply(Reply::Resolved), Action::EditRoot]
    );
    assert_eq!(ep.closed_at, Some(T0 + 840));
    assert!(ep.firing.is_empty());
    assert_eq!(ep.resolved, set(&["a"]));
}

#[test]
fn firing_again_after_a_resolve_opens_a_new_episode() {
    let first = opened();
    let n = notification("resolved", vec![resolved("a")]);
    let (closed, _) = update(step(Some(&first), &n, T0 + 840));

    let n = notification("firing", vec![alert("a", "firing", "2026-01-01T11:00:00Z")]);
    let (second, actions) = update(step(Some(&closed), &n, T0 + 3600));
    assert_eq!(actions, vec![Action::PostRoot]);
    assert_ne!(second.id, first.id);
    assert_eq!(second.opened_at, T0 + 3600);
    assert!(second.resolved.is_empty());
}

#[test]
fn late_copy_of_the_opening_notification_does_not_reopen() {
    let ep = opened();
    let n = notification("resolved", vec![resolved("a")]);
    let (closed, _) = update(step(Some(&ep), &n, T0 + 840));
    let late = notification("firing", vec![firing("a")]);
    assert_eq!(
        step(Some(&closed), &late, T0 + 845),
        Outcome::Ignored(Ignored::StaleDuplicate)
    );
}

#[test]
fn redelivered_opening_notification_names_the_same_episode() {
    // Nothing was saved after the first delivery (a crash, or the Matrix
    // send failed), so the retry starts from no state.
    let n = notification("firing", vec![firing("a")]);
    let (first, _) = update(step(None, &n, T0));
    let (second, _) = update(step(None, &n, T0 + 30));
    assert_eq!(first.id, second.id);
}

#[test]
fn resolve_without_an_episode_is_ignored() {
    let n = notification("resolved", vec![resolved("a")]);
    assert_eq!(
        step(None, &n, T0),
        Outcome::Ignored(Ignored::ResolvedWithoutEpisode)
    );
}

#[test]
fn alert_that_vanishes_counts_as_resolved() {
    // send_resolved: false, so a resolved alert is simply left out.
    let ep = opened();
    let n = notification("firing", vec![firing("a"), firing("b")]);
    let (ep, _) = update(step(Some(&ep), &n, T0 + 300));
    let n = notification("firing", vec![firing("b")]);
    let (ep, actions) = update(step(Some(&ep), &n, T0 + 600));
    assert_eq!(
        actions,
        vec![
            Action::Reply(Reply::PartlyResolved(vec!["a".into()])),
            Action::EditRoot
        ]
    );
    assert_eq!(ep.firing, set(&["b"]));
}

#[test]
fn truncated_list_does_not_resolve_the_alerts_it_left_out() {
    let ep = opened();
    let n = notification("firing", vec![firing("a"), firing("b")]);
    let (ep, _) = update(step(Some(&ep), &n, T0 + 300));

    let mut n = notification("firing", vec![firing("b")]);
    n.truncated_alerts = 1;
    let (ep, actions) = update(step(Some(&ep), &n, T0 + 4 * 3600));
    assert_eq!(actions, vec![Action::EditRoot]);
    assert_eq!(ep.firing, set(&["a", "b"]));

    // An explicit resolve still counts when the list is truncated.
    let mut n = notification("firing", vec![resolved("a"), firing("b")]);
    n.truncated_alerts = 1;
    let (ep, actions) = update(step(Some(&ep), &n, T0 + 5 * 3600));
    assert_eq!(
        actions[0],
        Action::Reply(Reply::PartlyResolved(vec!["a".into()]))
    );
    assert_eq!(ep.firing, set(&["b"]));
}

#[test]
fn alert_that_fires_again_inside_an_episode_rejoins() {
    let ep = opened();
    let n = notification("firing", vec![firing("a"), firing("b")]);
    let (ep, _) = update(step(Some(&ep), &n, T0 + 300));
    let n = notification("firing", vec![resolved("a"), firing("b")]);
    let (ep, _) = update(step(Some(&ep), &n, T0 + 600));
    let n = notification(
        "firing",
        vec![alert("a", "firing", "2026-01-01T10:12:00Z"), firing("b")],
    );
    let (ep, actions) = update(step(Some(&ep), &n, T0 + 900));
    assert_eq!(
        actions,
        vec![
            Action::Reply(Reply::Joined(vec!["a".into()])),
            Action::EditRoot
        ]
    );
    assert!(ep.resolved.is_empty());
}

#[test]
fn firing_notification_without_firing_alerts_is_ignored() {
    let n = notification("firing", vec![]);
    assert_eq!(
        step(None, &n, T0),
        Outcome::Ignored(Ignored::NoFiringAlerts)
    );
    let ep = opened();
    let n = notification("firing", vec![resolved("a")]);
    assert_eq!(
        step(Some(&ep), &n, T0 + 300),
        Outcome::Ignored(Ignored::NoFiringAlerts)
    );
}

#[test]
fn payload_parses_leniently() {
    // Go encodes nil maps as null; newer versions add fields.
    let n: Notification = serde_json::from_value(json!({
        "version": "4",
        "groupKey": "{}:{}",
        "status": "firing",
        "groupLabels": null,
        "commonAnnotations": null,
        "notification_reason": "first notification",
        "somethingNew": {"x": 1},
        "alerts": [{"status": "firing", "fingerprint": "a", "labels": null}],
    }))
    .unwrap();
    assert!(n.group_labels.is_empty());
    assert_eq!(n.notification_reason.as_deref(), Some("first notification"));
    assert_eq!(n.alerts.len(), 1);
}

#[test]
fn notification_reason_is_compared_with_the_decision() {
    let root = [Action::PostRoot];
    let join = [
        Action::Reply(Reply::Joined(vec!["b".into()])),
        Action::EditRoot,
    ];
    let partly = [
        Action::Reply(Reply::PartlyResolved(vec!["a".into()])),
        Action::EditRoot,
    ];
    let both = [join[0].clone(), partly[0].clone(), Action::EditRoot];
    let resolved = [Action::Reply(Reply::Resolved), Action::EditRoot];
    let repeat = [Action::EditRoot];

    assert_eq!(reason_agrees("first notification", &root), Some(true));
    assert_eq!(reason_agrees("new alerts added", &join), Some(true));
    assert_eq!(reason_agrees("some alerts resolved", &partly), Some(true));
    assert_eq!(reason_agrees("new alerts added", &both), Some(true));
    assert_eq!(reason_agrees("some alerts resolved", &both), Some(true));
    assert_eq!(reason_agrees("all alerts resolved", &resolved), Some(true));
    assert_eq!(
        reason_agrees("repeat interval elapsed", &repeat),
        Some(true)
    );

    // The service lost its state: Alertmanager says repeat, we open a thread.
    assert_eq!(reason_agrees("repeat interval elapsed", &root), Some(false));
    assert_eq!(reason_agrees("repeat interval elapsed", &join), Some(false));
    assert_eq!(reason_agrees("first notification", &repeat), Some(false));
    assert_eq!(reason_agrees("new alerts added", &partly), Some(false));
    // A reason this version has never heard of is not a disagreement.
    assert_eq!(reason_agrees("unknown", &repeat), None);
    assert_eq!(reason_agrees("something new", &root), None);
}
