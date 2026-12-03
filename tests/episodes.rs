//! The state machine against sequences of synthetic notifications.

use matrix_alert_threads::episodes::{
    Action, DUPLICATE_WINDOW_SECS, Episode, Finding, IRM_MATCH_SLACK_SECS, Ignored, IncidentChange,
    IrmChange, IrmState, Labels, Notification, Outcome, Reply, Route, close_unseen, confirmed,
    incident_change, irm_change, irm_episode, reason_agrees, reconcile, room_for, step,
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

// --- reconcile ---------------------------------------------------------

fn labels(pairs: &[(&str, &str)]) -> Labels {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn shop() -> Labels {
    labels(&[("alertname", "HighLatency"), ("namespace", "shop")])
}

/// What reconcile builds from Alertmanager's API: no groupKey.
fn found_by_reconcile(alerts: Vec<Value>) -> Notification {
    let mut n = notification("firing", alerts);
    n.group_key = String::new();
    n
}

#[test]
fn firing_group_without_an_episode_is_a_missing_thread() {
    let pager = vec!["pager".to_string()];
    let firing = vec![("pager".to_string(), shop())];
    assert_eq!(
        reconcile(&[], &pager, &firing),
        vec![Finding::MissingThread {
            receiver: "pager".into(),
            group_labels: shop()
        }]
    );
    // Known: nothing to do.
    assert_eq!(reconcile(&[opened()], &pager, &firing), vec![]);
}

#[test]
fn open_episode_whose_group_is_gone_is_an_unseen_resolve() {
    let ep = opened();
    let pager = vec!["pager".to_string()];
    assert_eq!(
        reconcile(std::slice::from_ref(&ep), &pager, &[]),
        vec![Finding::UnseenResolve {
            episode_id: ep.id.clone()
        }]
    );
    // The same labels under another receiver are another group.
    let other = vec![("email".to_string(), shop())];
    assert_eq!(
        reconcile(std::slice::from_ref(&ep), &pager, &other).len(),
        2
    );
    // An episode of a receiver reconcile was not asked about is left alone.
    let email = vec!["email".to_string()];
    assert_eq!(reconcile(std::slice::from_ref(&ep), &email, &[]), vec![]);
}

#[test]
fn findings_wait_out_the_grace_period() {
    let f = Finding::UnseenResolve {
        episode_id: "e".into(),
    };
    let (act, pending) = confirmed(vec![f.clone()], &Default::default(), T0, 120);
    assert!(act.is_empty());
    assert_eq!(pending[&f], T0);

    let (act, pending) = confirmed(vec![f.clone()], &pending, T0 + 60, 120);
    assert!(act.is_empty());
    assert_eq!(pending[&f], T0, "first seen is kept");

    let (act, after) = confirmed(vec![f.clone()], &pending, T0 + 120, 120);
    assert_eq!(act, vec![f.clone()]);
    assert!(after.is_empty());

    // A finding that went away (the webhook arrived after all) is forgotten,
    // and starts again from nothing if it comes back.
    let (_, pending) = confirmed(vec![], &pending, T0 + 60, 120);
    assert!(pending.is_empty());
    let (act, _) = confirmed(vec![f], &pending, T0 + 500, 120);
    assert!(act.is_empty());
}

#[test]
fn reconciled_episode_is_adopted_by_the_next_notification() {
    let n = found_by_reconcile(vec![firing("a")]);
    let (ep, actions) = update(step(None, &n, T0));
    assert_eq!(actions, vec![Action::PostRoot]);
    assert_eq!(ep.group_key, "");

    // The webhook's copy arrives seconds later with the same alerts. It is
    // not a duplicate: it carries the groupKey.
    let real = notification("firing", vec![firing("a")]);
    let (adopted, actions) = update(step(Some(&ep), &real, T0 + 5));
    assert_eq!(actions, vec![Action::EditRoot]);
    assert_eq!(adopted.id, ep.id, "same episode, same thread");
    assert_eq!(adopted.group_key, real.group_key);

    // From then on it behaves like any other.
    assert_eq!(
        step(Some(&adopted), &real, T0 + 10),
        Outcome::Ignored(Ignored::Duplicate)
    );
    let n = notification("resolved", vec![resolved("a")]);
    let (closed, _) = update(step(Some(&adopted), &n, T0 + 600));
    assert!(!closed.is_open());
}

#[test]
fn reconciled_episode_can_be_closed_by_a_resolve_notification() {
    let n = found_by_reconcile(vec![firing("a")]);
    let (ep, _) = update(step(None, &n, T0));
    let real = notification("resolved", vec![resolved("a")]);
    let (closed, actions) = update(step(Some(&ep), &real, T0 + 600));
    assert_eq!(
        actions,
        vec![Action::Reply(Reply::Resolved), Action::EditRoot]
    );
    assert_eq!(closed.group_key, real.group_key);
}

#[test]
fn reconciled_groups_get_distinct_episode_ids() {
    let a = found_by_reconcile(vec![firing("a")]);
    let mut b = found_by_reconcile(vec![firing("a")]);
    b.group_labels.insert("namespace".into(), "billing".into());
    let (ea, _) = update(step(None, &a, T0));
    let (eb, _) = update(step(None, &b, T0));
    assert_ne!(ea.id, eb.id);
}

#[test]
fn unseen_resolve_closes_the_episode() {
    let ep = opened();
    let (closed, actions) = close_unseen(&ep, T0 + 900);
    assert_eq!(
        actions,
        vec![Action::Reply(Reply::Resolved), Action::EditRoot]
    );
    assert_eq!(closed.closed_at, Some(T0 + 900));
    assert!(closed.firing.is_empty());
    assert_eq!(closed.resolved, set(&["a"]));
}

// --- routing -----------------------------------------------------------

#[test]
fn routes_pick_the_room_by_group_and_common_labels() {
    let routes = vec![
        Route {
            room: "!db:example.com".into(),
            matchers: labels(&[("team", "database")]),
        },
        Route {
            room: "!shop:example.com".into(),
            matchers: labels(&[("namespace", "shop"), ("severity", "critical")]),
        },
    ];
    let default = "!alerts:example.com";

    let mut n = notification("firing", vec![firing("a")]);
    assert_eq!(room_for(&routes, default, &n), default);

    n.common_labels.insert("severity".into(), "critical".into());
    assert_eq!(room_for(&routes, default, &n), "!shop:example.com");

    // First match wins.
    n.common_labels.insert("team".into(), "database".into());
    assert_eq!(room_for(&routes, default, &n), "!db:example.com");

    // A label only one alert carries does not route.
    let mut n = notification("firing", vec![firing("a"), firing("b")]);
    n.alerts[0].labels.insert("team".into(), "database".into());
    assert_eq!(room_for(&routes, default, &n), default);
    assert_eq!(room_for(&[], default, &n), default);
}

fn episode_at(id: &str, opened_at: i64, closed_at: Option<i64>) -> Episode {
    Episode {
        id: id.into(),
        group_key: "{}:{alertname=\"HighLatency\"}".into(),
        receiver: "pager".into(),
        group_labels: Labels::new(),
        opened_at,
        last_seen: opened_at,
        closed_at,
        firing: Default::default(),
        resolved: Default::default(),
    }
}

#[test]
fn irm_state_changes_are_relayed_once_each() {
    use IrmState::*;
    // Nothing said yet counts as firing.
    assert_eq!(irm_change(Firing, Firing, false), None);
    assert_eq!(
        irm_change(Firing, Acknowledged, true),
        Some(IrmChange::Acknowledged)
    );
    assert_eq!(irm_change(Acknowledged, Acknowledged, true), None);
    assert_eq!(
        irm_change(Acknowledged, Firing, false),
        Some(IrmChange::Unacknowledged)
    );
    assert_eq!(
        irm_change(Firing, Silenced, true),
        Some(IrmChange::Silenced)
    );
    assert_eq!(
        irm_change(Silenced, Firing, false),
        Some(IrmChange::Unsilenced)
    );
    assert_eq!(
        irm_change(Silenced, Acknowledged, true),
        Some(IrmChange::Acknowledged)
    );
    assert_eq!(
        irm_change(Resolved, Firing, false),
        Some(IrmChange::Reopened)
    );
}

#[test]
fn an_irm_resolve_is_relayed_only_when_a_person_did_it() {
    use IrmState::*;
    assert_eq!(
        irm_change(Acknowledged, Resolved, true),
        Some(IrmChange::Resolved)
    );
    // Resolved by Alertmanager's own resolve: the thread has said so.
    assert_eq!(irm_change(Acknowledged, Resolved, false), None);
    assert_eq!(irm_change(Firing, Resolved, false), None);
}

#[test]
fn irm_states_parse_from_the_api_names() {
    assert_eq!(IrmState::parse("new"), Some(IrmState::Firing));
    assert_eq!(IrmState::parse("firing"), Some(IrmState::Firing));
    assert_eq!(
        IrmState::parse("acknowledged"),
        Some(IrmState::Acknowledged)
    );
    assert_eq!(IrmState::parse("silenced"), Some(IrmState::Silenced));
    assert_eq!(IrmState::parse("resolved"), Some(IrmState::Resolved));
    assert_eq!(IrmState::parse("escalated"), None);
    for s in [
        IrmState::Firing,
        IrmState::Acknowledged,
        IrmState::Silenced,
        IrmState::Resolved,
    ] {
        assert_eq!(IrmState::parse(s.as_str()), Some(s));
    }
}

#[test]
fn an_irm_alert_group_matches_the_episode_it_was_created_in() {
    let first = episode_at("first", T0, Some(T0 + 600));
    let second = episode_at("second", T0 + 7200, None);
    let all = [first.clone(), second.clone()];

    assert_eq!(
        irm_episode(&all, T0 + 2).map(|e| e.id.as_str()),
        Some("first")
    );
    // IRM got the notification a moment before this service did.
    assert_eq!(
        irm_episode(&all, T0 - 3).map(|e| e.id.as_str()),
        Some("first")
    );
    assert_eq!(
        irm_episode(&all, T0 + 7201).map(|e| e.id.as_str()),
        Some("second")
    );
    // Created long after the first closed and before the second opened:
    // the notification for it has not arrived, so there is nothing to match.
    assert_eq!(irm_episode(&all, T0 + 3600), None);
    assert_eq!(irm_episode(&all, T0 - IRM_MATCH_SLACK_SECS - 1), None);
    assert_eq!(irm_episode(&[] as &[Episode], T0), None);
}

#[test]
fn incidents_are_announced_once_and_closed_once() {
    assert_eq!(incident_change(None, true), Some(IncidentChange::Declared));
    assert_eq!(incident_change(Some(true), true), None);
    assert_eq!(
        incident_change(Some(true), false),
        Some(IncidentChange::Resolved)
    );
    // First seen already resolved, and one reopened later.
    assert_eq!(incident_change(None, false), None);
    assert_eq!(incident_change(Some(false), false), None);
    assert_eq!(incident_change(Some(false), true), None);
}
