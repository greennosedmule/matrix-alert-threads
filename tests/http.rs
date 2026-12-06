//! The webhook end to end, against a mock homeserver.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use matrix_alert_threads::config::Secret;
use matrix_alert_threads::episodes::Route;
use matrix_alert_threads::matrix::{Matrix, MatrixError};
use matrix_alert_threads::reconcile::{self, Alertmanager, ReconcileError};
use matrix_alert_threads::render::{FIELD_PREFIX, MessageTypes};
use matrix_alert_threads::store::Store;
use matrix_alert_threads::webhook::{self, App, WEBHOOK_PATH};
use serde_json::{Value, json};
use wiremock::matchers::{body_string_contains, header, method, path, path_regex, query_param};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const ROOM: &str = "!alerts:example.com";
const ROOM_PATH: &str = "/_matrix/client/v3/rooms/%21alerts%3Aexample.com";
const ANY_ROOM_SEND_PATH: &str =
    r"^/_matrix/client/v3/rooms/[^/]+/send/m\.room\.message/mat-[0-9a-f]{32}$";
const SEND_PATH: &str =
    r"^/_matrix/client/v3/rooms/%21alerts%3Aexample\.com/send/m\.room\.message/mat-[0-9a-f]{32}$";

/// Answers each send with a new event ID: `$ev1`, `$ev2`, …
struct EventIds(AtomicUsize);

impl Respond for EventIds {
    fn respond(&self, _: &Request) -> ResponseTemplate {
        let n = self.0.fetch_add(1, Ordering::SeqCst) + 1;
        ResponseTemplate::new(200).set_body_json(json!({"event_id": format!("$ev{n}")}))
    }
}

struct Harness {
    homeserver: MockServer,
    app: Arc<App>,
    url: String,
    http: reqwest::Client,
}

impl Harness {
    async fn start() -> Self {
        Self::start_with(Vec::new()).await
    }

    async fn start_with(routes: Vec<Route>) -> Self {
        let homeserver = MockServer::start().await;
        Mock::given(method("PUT"))
            .and(path_regex(ANY_ROOM_SEND_PATH))
            .and(header("authorization", "Bearer matrix-token"))
            .respond_with(EventIds(AtomicUsize::new(0)))
            .mount(&homeserver)
            .await;

        let matrix = Matrix::new(&homeserver.uri(), Secret::new("matrix-token"), None).unwrap();
        let app = Arc::new(
            App::new(
                Store::open_in_memory().unwrap(),
                matrix,
                ROOM.into(),
                Secret::new("hook-token"),
                MessageTypes::default(),
            )
            .with_routes(routes),
        );
        let served = app.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}{WEBHOOK_PATH}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, webhook::router(served))
                .await
                .unwrap();
        });
        Self {
            homeserver,
            app,
            url,
            http: reqwest::Client::new(),
        }
    }

    async fn post(&self, body: &Value) -> u16 {
        self.http
            .post(&self.url)
            .bearer_auth("hook-token")
            .json(body)
            .send()
            .await
            .unwrap()
            .status()
            .as_u16()
    }

    /// The content of every send the homeserver received, in order, with the
    /// transaction ID it was sent under.
    async fn sends(&self) -> Vec<(String, Value)> {
        self.homeserver
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.method.as_str() == "PUT")
            .map(|r| {
                let txn = r.url.path().rsplit('/').next().unwrap().to_string();
                (txn, serde_json::from_slice(&r.body).unwrap())
            })
            .collect()
    }
}

fn alert(fp: &str, status: &str) -> Value {
    json!({
        "status": status,
        "labels": {"alertname": "HighLatency", "namespace": "shop", "pod": format!("web-{fp}")},
        "annotations": {"summary": "p99 latency above 2s"},
        "startsAt": "2026-01-01T10:00:00Z",
        "endsAt": "0001-01-01T00:00:00Z",
        "generatorURL": "https://prometheus.example.com/graph",
        "fingerprint": fp,
    })
}

fn notification(status: &str, alerts: Vec<Value>) -> Value {
    json!({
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
    })
}

fn rel(content: &Value) -> &str {
    content["m.relates_to"]["rel_type"].as_str().unwrap_or("")
}

#[tokio::test]
async fn requests_without_the_token_are_rejected() {
    let h = Harness::start().await;
    let body = notification("firing", vec![alert("1", "firing")]);
    for auth in [None, Some("Bearer wrong"), Some("Basic aG9vay10b2tlbg==")] {
        let mut req = h.http.post(&h.url).json(&body);
        if let Some(a) = auth {
            req = req.header("authorization", a);
        }
        assert_eq!(req.send().await.unwrap().status(), 401);
    }
    assert!(h.sends().await.is_empty());
}

#[tokio::test]
async fn a_body_that_is_not_a_notification_is_a_400() {
    let h = Harness::start().await;
    assert_eq!(h.post(&json!({"hello": "world"})).await, 400);
    assert!(h.sends().await.is_empty());
}

#[tokio::test]
async fn an_episode_becomes_one_thread() {
    let h = Harness::start().await;

    // Fire: the root.
    assert_eq!(
        h.post(&notification("firing", vec![alert("1", "firing")]))
            .await,
        200
    );
    // A second alert joins: a reply and an edit.
    assert_eq!(
        h.post(&notification(
            "firing",
            vec![alert("1", "firing"), alert("2", "firing")]
        ))
        .await,
        200
    );
    // One resolves: a reply and an edit.
    assert_eq!(
        h.post(&notification(
            "firing",
            vec![alert("1", "resolved"), alert("2", "firing")]
        ))
        .await,
        200
    );
    // All resolve: a reply and an edit.
    assert_eq!(
        h.post(&notification(
            "resolved",
            vec![alert("1", "resolved"), alert("2", "resolved")]
        ))
        .await,
        200
    );

    let sends = h.sends().await;
    let kinds: Vec<&str> = sends.iter().map(|(_, c)| rel(c)).collect();
    assert_eq!(
        kinds,
        [
            "",
            "m.thread",
            "m.replace",
            "m.thread",
            "m.replace",
            "m.thread",
            "m.replace"
        ]
    );

    let field = format!("{FIELD_PREFIX}.alert");
    let root = &sends[0].1;
    assert!(
        root["body"]
            .as_str()
            .unwrap()
            .starts_with("🔴 FIRING HighLatency (shop)")
    );
    assert_eq!(root[&field]["event"], "opened");
    let episode = root[&field]["episode_id"].clone();

    // Everything after the root points at the root's event ID, never at a
    // reply or an edit.
    for (_, c) in &sends[1..] {
        assert_eq!(c["m.relates_to"]["event_id"], "$ev1");
        assert_eq!(c["m.mentions"], json!({}));
        let f = c.get("m.new_content").unwrap_or(c);
        assert_eq!(f[&field]["episode_id"], episode);
    }
    assert_eq!(
        sends[1].1["body"],
        "1 more alert joined, 2 now firing\n• pod=web-2"
    );
    assert_eq!(
        sends[3].1["body"],
        "1 alert resolved, 1 still firing\n• pod=web-1"
    );
    assert!(
        sends[5].1["body"]
            .as_str()
            .unwrap()
            .starts_with("🟢 RESOLVED HighLatency (shop) after")
    );
    assert_eq!(sends[6].1["m.new_content"][&field]["status"], "resolved");

    // Firing again opens a second thread.
    let mut again = alert("1", "firing");
    again["startsAt"] = "2026-01-01T11:00:00Z".into();
    assert_eq!(h.post(&notification("firing", vec![again])).await, 200);
    let sends = h.sends().await;
    assert_eq!(sends.len(), 8);
    assert_eq!(rel(&sends[7].1), "");
    assert_ne!(sends[7].1[&field]["episode_id"], episode);
}

#[tokio::test]
async fn duplicate_deliveries_send_nothing_more() {
    let h = Harness::start().await;
    let open = notification("firing", vec![alert("1", "firing")]);
    assert_eq!(h.post(&open).await, 200);
    assert_eq!(h.post(&open).await, 200);
    assert_eq!(h.sends().await.len(), 1);

    let join = notification("firing", vec![alert("1", "firing"), alert("2", "firing")]);
    assert_eq!(h.post(&join).await, 200);
    assert_eq!(h.post(&join).await, 200);
    assert_eq!(h.sends().await.len(), 3);

    // A resolve for a group with no open episode has no thread to go to.
    let mut stray = notification("resolved", vec![alert("9", "resolved")]);
    stray["groupKey"] = "{}:{alertname=\"Other\"}".into();
    assert_eq!(h.post(&stray).await, 200);
    assert_eq!(h.sends().await.len(), 3);
}

#[tokio::test]
async fn a_matrix_failure_answers_5xx_and_the_retry_does_not_repeat_what_was_sent() {
    let h = Harness::start().await;
    assert_eq!(
        h.post(&notification("firing", vec![alert("1", "firing")]))
            .await,
        200
    );

    // The next edit fails once; the reply before it goes through.
    Mock::given(method("PUT"))
        .and(path_regex(SEND_PATH))
        .and(body_string_contains("m.replace"))
        .respond_with(
            ResponseTemplate::new(500)
                .set_body_json(json!({"errcode": "M_UNKNOWN", "error": "boom"})),
        )
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&h.homeserver)
        .await;

    let join = notification("firing", vec![alert("1", "firing"), alert("2", "firing")]);
    assert_eq!(h.post(&join).await, 502);
    // Alertmanager retries the same notification.
    assert_eq!(h.post(&join).await, 200);

    let sends = h.sends().await;
    let kinds: Vec<&str> = sends.iter().map(|(_, c)| rel(c)).collect();
    // root, reply, failed edit, edit: the reply was not sent a second time.
    assert_eq!(kinds, ["", "m.thread", "m.replace", "m.replace"]);
}

#[tokio::test]
async fn a_failed_root_is_retried_under_the_same_transaction_id() {
    let h = Harness::start().await;
    Mock::given(method("PUT"))
        .and(path_regex(SEND_PATH))
        .respond_with(ResponseTemplate::new(502))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&h.homeserver)
        .await;

    let open = notification("firing", vec![alert("1", "firing")]);
    assert_eq!(h.post(&open).await, 502);
    assert_eq!(h.post(&open).await, 200);
    let sends = h.sends().await;
    assert_eq!(sends.len(), 2);
    // Same transaction ID, so a homeserver that did store the first attempt
    // would not create a second root.
    assert_eq!(sends[0].0, sends[1].0);
}

#[tokio::test]
async fn a_rate_limited_send_waits_and_retries() {
    let h = Harness::start().await;
    Mock::given(method("PUT"))
        .and(path_regex(SEND_PATH))
        .respond_with(ResponseTemplate::new(429).set_body_json(
            json!({"errcode": "M_LIMIT_EXCEEDED", "error": "slow down", "retry_after_ms": 20}),
        ))
        .up_to_n_times(2)
        .with_priority(1)
        .mount(&h.homeserver)
        .await;
    assert_eq!(
        h.post(&notification("firing", vec![alert("1", "firing")]))
            .await,
        200
    );
    assert_eq!(h.sends().await.len(), 3);
}

async fn homeserver_for_prepare(encryption: ResponseTemplate) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"user_id": "@bot:example.com"})),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/join/%21alerts%3Aexample.com"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"room_id": ROOM})))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("{ROOM_PATH}/state/m.room.encryption/")))
        .respond_with(encryption)
        .mount(&server)
        .await;
    server
}

#[tokio::test]
async fn start_joins_the_room_and_accepts_an_unencrypted_one() {
    let server = homeserver_for_prepare(
        ResponseTemplate::new(404)
            .set_body_json(json!({"errcode": "M_NOT_FOUND", "error": "Event not found."})),
    )
    .await;
    let matrix = Matrix::new(&server.uri(), Secret::new("matrix-token"), None).unwrap();
    assert_eq!(matrix.prepare(ROOM).await.unwrap(), "@bot:example.com");
    let joins = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.method.as_str() == "POST")
        .count();
    assert_eq!(joins, 1);
}

#[tokio::test]
async fn presence_is_set_for_the_bot_with_a_plain_put() {
    let server = MockServer::start().await;
    for state in ["online", "offline"] {
        Mock::given(method("PUT"))
            .and(path(
                "/_matrix/client/v3/presence/%40bot%3Aexample.com/status",
            ))
            .and(header("authorization", "Bearer matrix-token"))
            .and(body_string_contains(format!(r#""presence":"{state}""#)))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .expect(1)
            .mount(&server)
            .await;
    }
    let matrix = Matrix::new(&server.uri(), Secret::new("matrix-token"), None).unwrap();
    matrix.set_presence("@bot:example.com", true).await.unwrap();
    matrix
        .set_presence("@bot:example.com", false)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_refused_presence_is_an_error_and_not_a_panic() {
    let server = MockServer::start().await;
    Mock::given(method("PUT"))
        .respond_with(
            ResponseTemplate::new(403)
                .set_body_json(json!({"errcode": "M_FORBIDDEN", "error": "no"})),
        )
        .mount(&server)
        .await;
    let matrix = Matrix::new(&server.uri(), Secret::new("matrix-token"), None).unwrap();
    let err = matrix
        .set_presence("@bot:example.com", true)
        .await
        .unwrap_err();
    assert!(matches!(err, MatrixError::Api { status: 403, .. }), "{err}");
}

#[tokio::test]
async fn start_refuses_an_encrypted_room() {
    let server = homeserver_for_prepare(
        ResponseTemplate::new(200).set_body_json(json!({"algorithm": "m.megolm.v1.aes-sha2"})),
    )
    .await;
    let matrix = Matrix::new(&server.uri(), Secret::new("matrix-token"), None).unwrap();
    assert!(matches!(
        matrix.prepare(ROOM).await,
        Err(MatrixError::Encrypted(_))
    ));
}

#[tokio::test]
async fn start_refuses_when_the_encryption_check_is_inconclusive() {
    let server = homeserver_for_prepare(
        ResponseTemplate::new(403)
            .set_body_json(json!({"errcode": "M_FORBIDDEN", "error": "not in room"})),
    )
    .await;
    let matrix = Matrix::new(&server.uri(), Secret::new("matrix-token"), None).unwrap();
    assert!(matches!(
        matrix.prepare(ROOM).await,
        Err(MatrixError::Api { status: 403, .. })
    ));
}

#[tokio::test]
async fn an_appservice_token_names_its_user_on_every_call() {
    let server = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path_regex(SEND_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"event_id": "$e"})))
        .mount(&server)
        .await;
    let matrix = Matrix::new(
        &server.uri(),
        Secret::new("as-token"),
        Some("@alerts:example.com".into()),
    )
    .unwrap();
    matrix
        .send(ROOM, "mat-00000000000000000000000000000000", &json!({}))
        .await
        .unwrap();
    let requests = server.received_requests().await.unwrap();
    assert_eq!(
        requests[0].url.query(),
        Some("user_id=%40alerts%3Aexample.com")
    );
}

// --- routing -----------------------------------------------------------

#[tokio::test]
async fn a_route_sends_the_whole_episode_to_its_room() {
    let h = Harness::start_with(vec![Route {
        room: "!db:example.com".into(),
        matchers: [("team".to_string(), "database".to_string())].into(),
    }])
    .await;

    let mut routed = notification("firing", vec![alert("1", "firing")]);
    routed["commonLabels"]["team"] = "database".into();
    assert_eq!(h.post(&routed).await, 200);
    // The label goes away, but the thread stays where it was opened.
    let join = notification("firing", vec![alert("1", "firing"), alert("2", "firing")]);
    assert_eq!(h.post(&join).await, 200);

    let mut other = notification("firing", vec![alert("9", "firing")]);
    other["groupKey"] = "{}:{alertname=\"Other\"}".into();
    assert_eq!(h.post(&other).await, 200);

    let rooms: Vec<String> = h
        .homeserver
        .received_requests()
        .await
        .unwrap()
        .iter()
        .map(|r| r.url.path().split('/').nth(5).unwrap().to_string())
        .collect();
    assert_eq!(
        rooms,
        [
            "%21db%3Aexample.com",
            "%21db%3Aexample.com",
            "%21db%3Aexample.com",
            "%21alerts%3Aexample.com"
        ]
    );
}

// --- metrics -----------------------------------------------------------

#[tokio::test]
async fn metrics_count_what_happened() {
    let h = Harness::start().await;
    let open = notification("firing", vec![alert("1", "firing")]);
    assert_eq!(h.post(&open).await, 200);
    assert_eq!(h.post(&open).await, 200); // duplicate
    let unauthenticated = h.http.post(&h.url).json(&open).send().await.unwrap();
    assert_eq!(unauthenticated.status(), 401);

    let url = h.url.replace(WEBHOOK_PATH, "/metrics");
    let text = h.http.get(url).send().await.unwrap().text().await.unwrap();
    for line in [
        "matrix_alert_threads_notifications_total{outcome=\"handled\"} 1",
        "matrix_alert_threads_notifications_total{outcome=\"ignored\"} 1",
        "matrix_alert_threads_notifications_total{outcome=\"rejected\"} 1",
        "matrix_alert_threads_notifications_total{outcome=\"failed\"} 0",
        "matrix_alert_threads_matrix_sends_total 1",
        "matrix_alert_threads_matrix_send_failures_total 0",
        "matrix_alert_threads_open_episodes 1",
        "matrix_alert_threads_reconcile_findings_total{kind=\"missing_thread\"} 0",
        "matrix_alert_threads_reconcile_errors_total 0",
    ] {
        assert!(text.contains(line), "missing {line:?} in:\n{text}");
    }
    let last: i64 = text
        .lines()
        .find_map(|l| l.strip_prefix("matrix_alert_threads_last_webhook_timestamp_seconds "))
        .unwrap()
        .parse()
        .unwrap();
    assert!(last > 1_700_000_000);
    // Nothing secret is exposed.
    assert!(!text.contains("token"));
}

// --- reconcile ---------------------------------------------------------

fn api_alert(fp: &str, state: &str) -> Value {
    json!({
        "fingerprint": fp,
        "labels": {"alertname": "HighLatency", "namespace": "shop", "pod": format!("web-{fp}")},
        "annotations": {"summary": "p99 latency above 2s"},
        "startsAt": "2026-01-01T10:00:00Z",
        "endsAt": "2026-01-01T10:20:00Z",
        "updatedAt": "2026-01-01T10:10:00Z",
        "generatorURL": "https://prometheus.example.com/graph",
        "receivers": [{"name": "pager"}],
        "status": {"state": state, "silencedBy": [], "inhibitedBy": []},
    })
}

fn api_group(alerts: Vec<Value>) -> Value {
    json!({
        "labels": {"alertname": "HighLatency", "namespace": "shop"},
        "receiver": {"name": "pager"},
        "alerts": alerts,
    })
}

async fn alertmanager(groups: Value) -> (MockServer, Alertmanager) {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v2/alerts/groups"))
        .and(query_param("receiver", "^(?:pager)$"))
        .and(query_param("active", "true"))
        .and(query_param("silenced", "false"))
        .and(query_param("inhibited", "false"))
        .respond_with(ResponseTemplate::new(200).set_body_json(groups))
        .mount(&server)
        .await;
    let am = Alertmanager::new(&server.uri(), None).unwrap();
    (server, am)
}

const NOW: i64 = 1_767_261_600;

fn pager() -> Vec<String> {
    vec!["pager".to_string()]
}

#[tokio::test]
async fn reconcile_opens_a_thread_for_a_group_whose_notification_was_lost() {
    let h = Harness::start().await;
    let (_server, am) = alertmanager(json!([api_group(vec![api_alert("1", "active")])])).await;
    let mut pending = BTreeMap::new();

    // First sight: inside the grace period, nothing is sent.
    let acted = reconcile::pass(&h.app, &am, &pager(), &mut pending, 120, NOW)
        .await
        .unwrap();
    assert_eq!(acted, 0);
    assert_eq!(pending.len(), 1);
    assert!(h.sends().await.is_empty());

    // Still there after the grace period: the thread is opened.
    let acted = reconcile::pass(&h.app, &am, &pager(), &mut pending, 120, NOW + 120)
        .await
        .unwrap();
    assert_eq!(acted, 1);
    assert!(pending.is_empty());
    let sends = h.sends().await;
    assert_eq!(sends.len(), 1);
    let root = &sends[0].1;
    let body = root["body"].as_str().unwrap();
    assert!(body.starts_with("🔴 FIRING HighLatency (shop): p99 latency above 2s"));
    assert!(body.contains("Found by reconcile: no notification arrived for this group."));
    let field = &root[format!("{FIELD_PREFIX}.alert")];
    assert_eq!(field["origin"], "reconcile");
    assert_eq!(field["group_key"], "");
    assert_eq!(field["alerts"][0]["fingerprint"], "1");

    // Another pass finds nothing left to do.
    let acted = reconcile::pass(&h.app, &am, &pager(), &mut pending, 0, NOW + 400)
        .await
        .unwrap();
    assert_eq!(acted, 0);

    // The webhook's next notification for the group lands in that thread
    // instead of opening a second one.
    let join = notification("firing", vec![alert("1", "firing"), alert("2", "firing")]);
    assert_eq!(h.post(&join).await, 200);
    let sends = h.sends().await;
    let kinds: Vec<&str> = sends.iter().map(|(_, c)| rel(c)).collect();
    assert_eq!(kinds, ["", "m.thread", "m.replace"]);
    assert_eq!(sends[1].1["m.relates_to"]["event_id"], "$ev1");
    let field = &sends[2].1["m.new_content"][format!("{FIELD_PREFIX}.alert")];
    assert_eq!(field["origin"], "webhook");
    assert_eq!(field["group_key"], join["groupKey"]);
}

#[tokio::test]
async fn reconcile_closes_a_thread_whose_resolve_was_lost() {
    let h = Harness::start().await;
    assert_eq!(
        h.post(&notification("firing", vec![alert("1", "firing")]))
            .await,
        200
    );
    // Alertmanager no longer lists the group.
    let (_server, am) = alertmanager(json!([])).await;
    let mut pending = BTreeMap::new();
    let acted = reconcile::pass(&h.app, &am, &pager(), &mut pending, 0, NOW)
        .await
        .unwrap();
    assert_eq!(acted, 1);

    let sends = h.sends().await;
    let kinds: Vec<&str> = sends.iter().map(|(_, c)| rel(c)).collect();
    assert_eq!(kinds, ["", "m.thread", "m.replace"]);
    let reply = sends[1].1["body"].as_str().unwrap();
    assert!(
        reply.starts_with("🟢 RESOLVED HighLatency (shop) after"),
        "{reply}"
    );
    assert!(
        reply.ends_with("No resolve notification arrived: the group is gone from Alertmanager.")
    );
    let field = &sends[2].1["m.new_content"][format!("{FIELD_PREFIX}.alert")];
    assert_eq!(field["status"], "resolved");
    assert_eq!(field["origin"], "reconcile");

    assert!(h.app.store.open_episodes().await.unwrap().is_empty());
    // A late resolve notification now has nothing to close.
    assert_eq!(
        h.post(&notification("resolved", vec![alert("1", "resolved")]))
            .await,
        200
    );
    assert_eq!(h.sends().await.len(), 3);
}

#[tokio::test]
async fn reconcile_leaves_matching_groups_and_suppressed_alerts_alone() {
    let h = Harness::start().await;
    assert_eq!(
        h.post(&notification("firing", vec![alert("1", "firing")]))
            .await,
        200
    );
    let mut silenced = api_group(vec![api_alert("7", "suppressed")]);
    silenced["labels"]["alertname"] = "Quiet".into();
    let (_server, am) = alertmanager(json!(
        [api_group(vec![api_alert("1", "active")]), silenced,]
    ))
    .await;
    let mut pending = BTreeMap::new();
    let acted = reconcile::pass(&h.app, &am, &pager(), &mut pending, 0, NOW)
        .await
        .unwrap();
    assert_eq!(acted, 0);
    assert_eq!(h.sends().await.len(), 1);
}

#[tokio::test]
async fn a_failed_read_of_alertmanager_closes_nothing() {
    let h = Harness::start().await;
    assert_eq!(
        h.post(&notification("firing", vec![alert("1", "firing")]))
            .await,
        200
    );
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&server)
        .await;
    let am = Alertmanager::new(&server.uri(), None).unwrap();
    let mut pending = BTreeMap::new();
    let result = reconcile::pass(&h.app, &am, &pager(), &mut pending, 0, NOW).await;
    assert!(matches!(result, Err(ReconcileError::Status(503))));
    assert_eq!(h.app.store.open_episodes().await.unwrap().len(), 1);
    assert_eq!(h.sends().await.len(), 1);
}
