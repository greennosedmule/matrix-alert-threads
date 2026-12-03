//! A whole episode as Alertmanager 0.35 sent it, replayed through the state
//! machine and the renderer.
//!
//! The payloads in `tests/fixtures/episode` were captured from a test alert
//! and then had every label value, name, address and fingerprint replaced.
//! Their shape is real: field order, `notification_reason`, `routeLabels`,
//! and a `generatorURL` that is not a valid URL.

use matrix_alert_threads::episodes::{
    Action, Episode, Notification, Outcome, Reply, reason_agrees, step,
};
use matrix_alert_threads::render::{self, MsgType};

fn load(name: &str) -> Notification {
    let path = format!(
        "{}/tests/fixtures/episode/{name}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

#[test]
fn captured_episode_replays_as_one_thread() {
    const T0: i64 = 1_767_229_975; // 2026-01-01T01:12:55Z
    let a = "1111111111111111".to_string();
    let b = "2222222222222222".to_string();
    let steps = [
        ("1-first", 0, vec![Action::PostRoot]),
        (
            "2-joined",
            180,
            vec![
                Action::Reply(Reply::Joined(vec![b.clone()])),
                Action::EditRoot,
            ],
        ),
        ("3-repeat", 540, vec![Action::EditRoot]),
        (
            "4-partly-resolved",
            840,
            vec![
                Action::Reply(Reply::PartlyResolved(vec![a.clone()])),
                Action::EditRoot,
            ],
        ),
        (
            "5-resolved",
            1080,
            vec![Action::Reply(Reply::Resolved), Action::EditRoot],
        ),
    ];

    let mut episode: Option<Episode> = None;
    for (name, after, expected) in steps {
        let n = load(name);
        let Outcome::Update {
            episode: next,
            actions,
        } = step(episode.as_ref(), &n, T0 + after)
        else {
            panic!("{name}: ignored");
        };
        assert_eq!(actions, expected, "{name}");
        // Alertmanager's own account of why it sent this one agrees.
        let reason = n.notification_reason.as_deref().unwrap();
        assert_eq!(
            reason_agrees(reason, &actions),
            Some(true),
            "{name}: {reason}"
        );

        // Everything the service would send renders, and no link is made
        // from the malformed generatorURL.
        for action in &actions {
            let content = match action {
                Action::PostRoot => render::root(&next, &n, MsgType::Text),
                Action::Reply(r) => render::reply(&next, &n, r, "$root", MsgType::Text),
                Action::EditRoot => render::edit(&next, &n, "$root", MsgType::Text, T0 + after),
            };
            let text = content.to_string();
            assert!(!text.contains(">source</a>"), "{name}: {text}");
            assert!(text.contains("ConfigMapPresent") || matches!(action, Action::Reply(_)));
        }
        if let Some(prev) = &episode {
            assert_eq!(prev.id, next.id, "{name}: one episode throughout");
        }
        episode = Some(next);
    }

    let episode = episode.unwrap();
    assert!(!episode.is_open());
    assert_eq!(episode.receiver, "chat");
    assert_eq!(episode.resolved.len(), 2);
}

#[test]
fn captured_root_reads_as_expected() {
    let n = load("1-first");
    let Outcome::Update { episode, .. } = step(None, &n, 0) else {
        panic!("ignored");
    };
    let content = render::root(&episode, &n, MsgType::Text);
    // A lone alert's labels are all common, so no list; and the internal
    // http:// Alertmanager URL is still a link.
    assert_eq!(
        content["body"],
        "🔴 FIRING ConfigMapPresent (sandbox): A demo ConfigMap exists\n\
         1 alert firing\n\
         Alertmanager: http://alertmanager-0:9093"
    );
}
