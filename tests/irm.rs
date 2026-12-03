//! The IRM relay against a mock IRM and a mock homeserver.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use matrix_alert_threads::config::{IrmConfig, Secret};
use matrix_alert_threads::episodes::Notification;
use matrix_alert_threads::irm::{self, Irm, IrmError};
use matrix_alert_threads::matrix::Matrix;
use matrix_alert_threads::render::{FIELD_PREFIX, MessageTypes};
use matrix_alert_threads::store::Store;
use matrix_alert_threads::webhook::{self, App};
use serde_json::{Value, json};
use wiremock::matchers::{header, method, path, path_regex};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const ROOM: &str = "!alerts:example.com";
const GROUP_KEY: &str = "{}:{alertname=\"HighLatency\", namespace=\"shop\"}";
const T0: i64 = 1_767_261_600; // 2026-01-01T10:00:00Z

/// Answers each send with a new event ID: `$ev1`, `$ev2`, …
struct EventIds(AtomicUsize);

impl Respond for EventIds {
    fn respond(&self, _: &Request) -> ResponseTemplate {
        let n = self.0.fetch_add(1, Ordering::SeqCst) + 1;
        ResponseTemplate::new(200).set_body_json(json!({"event_id": format!("$ev{n}")}))
    }
}

/// What the mock IRM holds. Tests change it between passes.
#[derive(Default)]
struct World {
    groups: Vec<Value>,
    incidents: Vec<Value>,
    activity: Value,
}

struct Harness {
    homeserver: MockServer,
    irm_server: MockServer,
    world: Arc<Mutex<World>>,
    app: Arc<App>,
    irm: Irm,
    config: IrmConfig,
}

fn query(req: &Request, name: &str) -> Option<String> {
    req.url
        .query_pairs()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.into_owned())
}

impl Harness {
    async fn start() -> Self {
        let homeserver = MockServer::start().await;
        Mock::given(method("PUT"))
            .and(path_regex(
                r"^/_matrix/client/v3/rooms/[^/]+/send/m\.room\.message/mat-[0-9a-f]{32}$",
            ))
            .respond_with(EventIds(AtomicUsize::new(0)))
            .mount(&homeserver)
            .await;
        let matrix = Matrix::new(&homeserver.uri(), Secret::new("matrix-token"), None).unwrap();
        let app = Arc::new(App::new(
            Store::open_in_memory().unwrap(),
            matrix,
            ROOM.into(),
            Secret::new("hook-token"),
            MessageTypes::default(),
        ));

        let irm_server = MockServer::start().await;
        let world = Arc::new(Mutex::new(World::default()));

        let w = world.clone();
        Mock::given(method("GET"))
            .and(path("/oncall/api/v1/alert_groups"))
            .and(header("authorization", "Bearer irm-token"))
            .and(header("x-grafana-url", irm_server.uri().as_str()))
            .respond_with(move |req: &Request| {
                let world = w.lock().unwrap();
                let (id, state) = (query(req, "id"), query(req, "state"));
                let results: Vec<&Value> = world
                    .groups
                    .iter()
                    .filter(|g| id.as_deref().is_none_or(|id| g["id"] == id))
                    .filter(|g| state.as_deref().is_none_or(|s| g["state"] == s))
                    .collect();
                ResponseTemplate::new(200).set_body_json(json!({"next": null, "results": results}))
            })
            .mount(&irm_server)
            .await;
        Mock::given(method("GET"))
            .and(path("/oncall/api/v1/alerts"))
            .respond_with(|req: &Request| {
                // Group IDs starting with X stand for another integration's
                // payload, which has no groupKey.
                let id = query(req, "alert_group_id").unwrap_or_default();
                let payload = if id.starts_with('X') {
                    json!({"title": "not Alertmanager"})
                } else {
                    json!({"groupKey": GROUP_KEY, "status": "firing"})
                };
                ResponseTemplate::new(200)
                    .set_body_json(json!({"results": [{"id": "A1", "payload": payload}]}))
            })
            .mount(&irm_server)
            .await;
        Mock::given(method("GET"))
            .and(path("/oncall/api/v1/users/U1"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"id": "U1", "username": "alice <b>@room</b>"})),
            )
            .mount(&irm_server)
            .await;
        let w = world.clone();
        Mock::given(method("POST"))
            .and(path(
                "/api/plugins/grafana-irm-app/resources/api/v1/IncidentsService.QueryIncidentPreviews",
            ))
            .and(header("authorization", "Bearer irm-token"))
            .respond_with(move |_: &Request| {
                let world = w.lock().unwrap();
                ResponseTemplate::new(200).set_body_json(json!({
                    "cursor": {"hasMore": false, "nextValue": ""},
                    "incidentPreviews": world.incidents,
                }))
            })
            .mount(&irm_server)
            .await;
        let w = world.clone();
        Mock::given(method("POST"))
            .and(path(
                "/api/plugins/grafana-irm-app/resources/api/v1/ActivityService.QueryActivity",
            ))
            .respond_with(move |_: &Request| {
                ResponseTemplate::new(200).set_body_json(w.lock().unwrap().activity.clone())
            })
            .mount(&irm_server)
            .await;

        let irm = Irm::new(
            &format!("{}/oncall", irm_server.uri()),
            &irm_server.uri(),
            Secret::new("irm-token"),
        )
        .unwrap();
        let config = IrmConfig {
            oncall_url: format!("{}/oncall", irm_server.uri()),
            grafana_url: irm_server.uri(),
            integrations: vec!["CINT1".into()],
            interval_secs: 30,
            incidents: true,
            include_drills: false,
        };
        Self {
            homeserver,
            irm_server,
            world,
            app,
            irm,
            config,
        }
    }

    async fn pass(&self, now: i64) -> Result<usize, IrmError> {
        irm::pass(&self.app, &self.irm, &self.config, now).await
    }

    fn set_groups(&self, groups: Vec<Value>) {
        self.world.lock().unwrap().groups = groups;
    }

    fn set_incidents(&self, incidents: Vec<Value>) {
        self.world.lock().unwrap().incidents = incidents;
    }

    async fn fire(&self, now: i64) {
        webhook::process(&self.app, &notification("firing"), now)
            .await
            .unwrap();
    }

    /// The content of every message sent to the homeserver, in order.
    async fn sends(&self) -> Vec<Value> {
        self.homeserver
            .received_requests()
            .await
            .unwrap()
            .iter()
            .map(|r| serde_json::from_slice(&r.body).unwrap())
            .collect()
    }
}

fn notification(status: &str) -> Notification {
    serde_json::from_value(json!({
        "version": "4",
        "groupKey": GROUP_KEY,
        "truncatedAlerts": 0,
        "status": status,
        "receiver": "pager",
        "groupLabels": {"alertname": "HighLatency", "namespace": "shop"},
        "commonLabels": {"alertname": "HighLatency", "namespace": "shop"},
        "commonAnnotations": {"summary": "p99 latency above 2s"},
        "externalURL": "https://alertmanager.example.com",
        "alerts": [{
            "status": status,
            "labels": {"alertname": "HighLatency", "namespace": "shop", "pod": "web-1"},
            "annotations": {"summary": "p99 latency above 2s"},
            "startsAt": "2026-01-01T10:00:00Z",
            "endsAt": "0001-01-01T00:00:00Z",
            "generatorURL": "https://prometheus.example.com/graph",
            "fingerprint": "a1",
        }],
    }))
    .unwrap()
}

fn group(id: &str, state: &str, created_at: &str) -> Value {
    json!({
        "id": id,
        "integration_id": "CINT1",
        "state": state,
        "created_at": created_at,
        "acknowledged_by": null,
        "resolved_by": null,
        "title": "HighLatency (shop)",
        "permalinks": {
            "web": format!("https://stack.example.com/a/grafana-irm-app/alert-groups/{id}"),
        },
    })
}

fn with(mut v: Value, key: &str, value: Value) -> Value {
    v[key] = value;
    v
}

fn irm_field(content: &Value) -> &Value {
    &content[format!("{FIELD_PREFIX}.irm")]
}

fn incident_field(content: &Value) -> &Value {
    &content[format!("{FIELD_PREFIX}.incident")]
}

#[tokio::test]
async fn an_acknowledgement_is_said_once_in_the_thread() {
    let h = Harness::start().await;
    h.fire(T0).await;
    h.set_groups(vec![group("I1", "new", "2026-01-01T10:00:02.5Z")]);
    assert_eq!(h.pass(T0 + 30).await.unwrap(), 0);
    assert_eq!(h.sends().await.len(), 1, "a firing group is not news");

    let acked = with(
        group("I1", "acknowledged", "2026-01-01T10:00:02.5Z"),
        "acknowledged_by",
        json!("U1"),
    );
    h.set_groups(vec![acked.clone()]);
    assert_eq!(h.pass(T0 + 60).await.unwrap(), 1);
    assert_eq!(h.pass(T0 + 90).await.unwrap(), 0);

    let sends = h.sends().await;
    assert_eq!(sends.len(), 2);
    let ack = &sends[1];
    assert_eq!(ack["msgtype"], "m.notice");
    assert_eq!(ack["m.relates_to"]["rel_type"], "m.thread");
    assert_eq!(ack["m.relates_to"]["event_id"], "$ev1");
    assert_eq!(ack["m.mentions"], json!({}));
    assert!(
        ack["body"]
            .as_str()
            .unwrap()
            .starts_with("Acknowledged in IRM by alice <b>@room</b> (alert group: https://")
    );
    // The name came from IRM: it is escaped like alert text.
    let html = ack["formatted_body"].as_str().unwrap();
    assert!(html.contains("alice &lt;b&gt;@room&lt;/b&gt;"), "{html}");
    assert!(html.contains(
        "<a href=\"https://stack.example.com/a/grafana-irm-app/alert-groups/I1\">alert group</a>"
    ));
    let field = irm_field(ack);
    assert_eq!(field["event"], "acknowledged");
    assert_eq!(field["state"], "acknowledged");
    assert_eq!(field["alert_group_id"], "I1");
    assert_eq!(field["group_key"], GROUP_KEY);
    assert_eq!(field["seq"], 1);
    assert!(ack.get(format!("{FIELD_PREFIX}.alert")).is_none());

    // Taken back, then acknowledged again: both are said, the second
    // acknowledgement is not mistaken for a resend of the first.
    h.set_groups(vec![group("I1", "new", "2026-01-01T10:00:02.5Z")]);
    assert_eq!(h.pass(T0 + 120).await.unwrap(), 1);
    h.set_groups(vec![acked]);
    assert_eq!(h.pass(T0 + 150).await.unwrap(), 1);
    let sends = h.sends().await;
    assert_eq!(sends.len(), 4);
    assert_eq!(irm_field(&sends[2])["event"], "unacknowledged");
    assert_eq!(irm_field(&sends[3])["event"], "acknowledged");
    assert_eq!(irm_field(&sends[3])["seq"], 3);
}

#[tokio::test]
async fn a_resolve_is_relayed_only_when_a_person_did_it() {
    let h = Harness::start().await;
    h.fire(T0).await;
    h.set_groups(vec![group("I1", "new", "2026-01-01T10:00:01Z")]);
    h.pass(T0 + 30).await.unwrap();

    // Resolved by Alertmanager's resolve: the group leaves the active lists
    // and is found by ID, with nobody named. The thread says nothing more.
    h.set_groups(vec![group("I1", "resolved", "2026-01-01T10:00:01Z")]);
    assert_eq!(h.pass(T0 + 60).await.unwrap(), 0);
    assert_eq!(h.sends().await.len(), 1);
    // It is no longer followed: no request names it on the next pass.
    let before = h.irm_server.received_requests().await.unwrap().len();
    h.pass(T0 + 90).await.unwrap();
    let asked: Vec<String> = h.irm_server.received_requests().await.unwrap()[before..]
        .iter()
        .filter_map(|r| query(r, "id"))
        .collect();
    assert!(asked.is_empty(), "{asked:?}");

    // A second alert group, resolved by hand.
    h.set_groups(vec![group("I2", "silenced", "2026-01-01T10:00:03Z")]);
    assert_eq!(h.pass(T0 + 120).await.unwrap(), 1);
    h.set_groups(vec![with(
        group("I2", "resolved", "2026-01-01T10:00:03Z"),
        "resolved_by",
        json!({"pk": "U9", "username": "bob"}),
    )]);
    assert_eq!(h.pass(T0 + 150).await.unwrap(), 1);
    let sends = h.sends().await;
    assert_eq!(sends.len(), 3);
    assert!(
        sends[1]["body"]
            .as_str()
            .unwrap()
            .starts_with("Silenced in IRM (")
    );
    assert!(
        sends[2]["body"]
            .as_str()
            .unwrap()
            .starts_with("Resolved in IRM by bob (")
    );
    assert_eq!(irm_field(&sends[2])["by"], "bob");
}

#[tokio::test]
async fn a_group_seen_before_its_thread_exists_is_matched_later() {
    let h = Harness::start().await;
    // IRM has the group, acknowledged, before the notification got here.
    h.set_groups(vec![
        with(
            group("I1", "acknowledged", "2026-01-01T10:00:00Z"),
            "acknowledged_by",
            json!("U1"),
        ),
        // Another integration's kind of payload: never matched.
        group("X1", "acknowledged", "2026-01-01T10:00:00Z"),
    ]);
    assert_eq!(h.pass(T0 + 5).await.unwrap(), 0);
    assert!(h.sends().await.is_empty());

    h.fire(T0 + 20).await;
    assert_eq!(h.pass(T0 + 35).await.unwrap(), 1);
    let sends = h.sends().await;
    assert_eq!(sends.len(), 2);
    assert_eq!(irm_field(&sends[1])["alert_group_id"], "I1");

    // An alert group from long before this episode is not put in its thread.
    h.set_groups(vec![with(
        group("I0", "acknowledged", "2026-01-01T08:00:00Z"),
        "acknowledged_by",
        json!("U1"),
    )]);
    assert_eq!(h.pass(T0 + 65).await.unwrap(), 0);
}

#[tokio::test]
async fn an_incident_declared_from_an_alert_group_goes_in_its_thread() {
    let h = Harness::start().await;
    h.fire(T0).await;
    h.set_groups(vec![group("I1", "new", "2026-01-01T10:00:01Z")]);
    h.set_incidents(vec![
        json!({"incidentID": "42", "title": "Shop is <i>down</i>", "status": "active",
               "severityLabel": "critical", "isDrill": false}),
        // Old news and a drill: neither is announced.
        json!({"incidentID": "7", "title": "Last week", "status": "resolved"}),
        json!({"incidentID": "43", "title": "Practice", "status": "active", "isDrill": true}),
    ]);
    h.world.lock().unwrap().activity = json!({"activityItems": [{
        "activityKind": "contextAttached",
        "url": "https://stack.example.com/a/grafana-irm-app/alert-groups/I1",
    }]});
    assert_eq!(h.pass(T0 + 30).await.unwrap(), 1);
    assert_eq!(h.pass(T0 + 60).await.unwrap(), 0);

    let sends = h.sends().await;
    assert_eq!(sends.len(), 2);
    let declared = &sends[1];
    assert_eq!(declared["msgtype"], "m.text");
    assert_eq!(declared["m.relates_to"]["event_id"], "$ev1");
    assert_eq!(declared["m.mentions"], json!({}));
    assert!(
        declared["body"]
            .as_str()
            .unwrap()
            .starts_with("Incident declared: Shop is <i>down</i> [critical] (incident: ")
    );
    assert!(
        declared["formatted_body"]
            .as_str()
            .unwrap()
            .contains("Shop is &lt;i&gt;down&lt;/i&gt;")
    );
    let field = incident_field(declared);
    assert_eq!(field["event"], "declared");
    assert_eq!(field["incident_id"], "42");
    assert_eq!(field["alert_group_id"], "I1");
    assert_eq!(field["severity"], "critical");
    assert!(field["episode_id"].is_string());
    assert!(
        field["url"]
            .as_str()
            .unwrap()
            .ends_with("/a/grafana-irm-app/incidents/42")
    );

    h.set_incidents(vec![json!({"incidentID": "42", "title": "Shop is down",
                                "status": "resolved", "severityLabel": "critical"})]);
    assert_eq!(h.pass(T0 + 90).await.unwrap(), 1);
    assert_eq!(h.pass(T0 + 120).await.unwrap(), 0);
    let sends = h.sends().await;
    assert_eq!(sends.len(), 3);
    assert_eq!(incident_field(&sends[2])["event"], "resolved");
    assert_eq!(sends[2]["m.relates_to"]["event_id"], "$ev1");
}

#[tokio::test]
async fn an_incident_declared_by_hand_goes_to_the_room_on_its_own() {
    let mut h = Harness::start().await;
    h.config.include_drills = true;
    h.set_incidents(vec![
        json!({"incidentID": "50", "title": "Practice", "status": "active",
                                "isDrill": true}),
    ]);
    h.world.lock().unwrap().activity = json!({"activityItems": []});
    assert_eq!(h.pass(T0).await.unwrap(), 1);

    h.set_incidents(vec![
        json!({"incidentID": "50", "title": "Practice", "status": "resolved",
                                "isDrill": true}),
    ]);
    assert_eq!(h.pass(T0 + 30).await.unwrap(), 1);

    let sends = h.sends().await;
    assert_eq!(sends.len(), 2);
    assert!(sends[0].get("m.relates_to").is_none());
    assert!(
        sends[0]["body"]
            .as_str()
            .unwrap()
            .starts_with("Drill incident declared: Practice (")
    );
    assert_eq!(incident_field(&sends[0])["episode_id"], Value::Null);
    assert_eq!(incident_field(&sends[0])["is_drill"], true);
    // The resolve hangs under the declaration.
    assert_eq!(sends[1]["m.relates_to"]["event_id"], "$ev1");
    assert!(
        sends[1]["body"]
            .as_str()
            .unwrap()
            .starts_with("Drill incident resolved: Practice")
    );

    let requests = h.homeserver.received_requests().await.unwrap();
    assert!(requests[0].url.path().contains("%21alerts%3Aexample.com"));
}

#[tokio::test]
async fn incidents_can_be_left_out() {
    let mut h = Harness::start().await;
    h.config.incidents = false;
    h.set_incidents(vec![
        json!({"incidentID": "60", "title": "x", "status": "active"}),
    ]);
    assert_eq!(h.pass(T0).await.unwrap(), 0);
    assert!(h.sends().await.is_empty());
    let asked_incidents = h
        .irm_server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .any(|r| r.method.as_str() == "POST");
    assert!(!asked_incidents);
}

#[tokio::test]
async fn a_rate_limit_stops_the_pass_and_names_the_wait() {
    let h = Harness::start().await;
    h.fire(T0).await;
    h.irm_server.reset().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(429).insert_header("retry-after", "7"))
        .mount(&h.irm_server)
        .await;
    assert!(matches!(
        h.pass(T0 + 30).await,
        Err(IrmError::RateLimited(7))
    ));
    assert_eq!(h.sends().await.len(), 1);

    h.irm_server.reset().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&h.irm_server)
        .await;
    assert!(matches!(h.pass(T0 + 60).await, Err(IrmError::Status(503))));
}

#[tokio::test]
async fn a_next_page_on_another_host_is_not_followed() {
    let h = Harness::start().await;
    let elsewhere = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"results": []})))
        .mount(&elsewhere)
        .await;
    h.irm_server.reset().await;
    Mock::given(method("GET"))
        .and(path("/oncall/api/v1/alert_groups"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "next": format!("{}/oncall/api/v1/alert_groups?page=2", elsewhere.uri()),
            "results": [],
        })))
        .mount(&h.irm_server)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"incidentPreviews": []})))
        .mount(&h.irm_server)
        .await;
    assert_eq!(h.pass(T0).await.unwrap(), 0);
    // The token never left for the host the answer named.
    assert!(elsewhere.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn a_matrix_failure_is_retried_on_the_next_pass_without_a_duplicate() {
    let h = Harness::start().await;
    h.fire(T0).await;
    h.set_groups(vec![with(
        group("I1", "acknowledged", "2026-01-01T10:00:01Z"),
        "acknowledged_by",
        json!("U1"),
    )]);
    h.homeserver.reset().await;
    Mock::given(method("PUT"))
        .respond_with(ResponseTemplate::new(500).set_body_json(json!({"errcode": "M_UNKNOWN"})))
        .mount(&h.homeserver)
        .await;
    assert!(matches!(h.pass(T0 + 30).await, Err(IrmError::Process(_))));

    h.homeserver.reset().await;
    Mock::given(method("PUT"))
        .respond_with(EventIds(AtomicUsize::new(10)))
        .mount(&h.homeserver)
        .await;
    assert_eq!(h.pass(T0 + 60).await.unwrap(), 1);
    assert_eq!(h.pass(T0 + 90).await.unwrap(), 0);
    let sends = h.sends().await;
    assert_eq!(sends.len(), 1);
    assert_eq!(irm_field(&sends[0])["event"], "acknowledged");
}
