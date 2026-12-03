# PLAN: matrix-alert-threads

A small self-hosted service that turns Prometheus Alertmanager notifications
into Matrix threads: one thread per alert-group episode, kept up to date as
alerts join, repeat and resolve. Optionally it relays Grafana Cloud IRM state
(acknowledged, incident declared, resolved) into the same thread.

This repository is meant to be public. Nothing in it may name a real host,
domain, user, room or organisation: examples use `example.com`, fixtures are
synthetic, and deployment-specific values come from configuration. This file
goes away once v0.3 is built; the README and docs replace it.

## Why it exists

Checked on 2026-12-02: no maintained project posts one thread per alert group.

- `metio/matrix-alertmanager-receiver`, Alertmanager's proposed native
  `matrix_configs` (PR #5716) and hookshot's generic webhooks are stateless:
  one message per notification.
- `awesome-it/maubot-alerts` is the closest. It keeps per-group state and edits
  one message in place, but has no threads, needs maubot, and is AGPL. Read it
  for ideas; copy no code from it.
- Grafana rejected a native Matrix contact point (grafana/alerting#533), and
  IRM's chat integrations are Slack, Teams and Telegram only.

It is a notifier, not a bridge: it relays no conversation and puppets no users.

## Non-goals

- No LLM, and no investigation of alerts. Other bots can do that by reading the
  structured field on the thread root (see "Event format").
- No end-to-end encryption in v1. The room must be unencrypted.
- No room creation or administration. A person creates the room and invites the
  bot.
- No writes to Alertmanager or IRM in v1 (no silences, acks or notes).

## Behaviour

### Episodes

Alertmanager's `groupKey` identifies a route plus its group labels. It is the
same every time that group fires, so it cannot identify a thread by itself. The
service keeps an **episode** per `groupKey`:

- An episode opens on a `firing` notification for a `groupKey` with no open
  episode. That notification becomes the thread root.
- A `firing` notification for an open episode is compared with the episode's
  known alert fingerprints:
  - new fingerprints: post "N more alerts joined" in the thread and edit the
    root;
  - some alerts resolved while others still fire: post the partial resolve and
    edit the root;
  - nothing changed (a `repeat_interval` re-send): edit the root's "last seen"
    only, and post nothing.
- A `resolved` notification closes the episode: post the resolve, edit the root
  to show it resolved and for how long it fired.
- The next `firing` for that `groupKey` opens a new episode and a new thread.

Alertmanager 0.32 and later send a `notification_reason` in the webhook
payload (values in `docs/reference.md`). The service carries it through in the
structured field but decides on the fingerprint comparison alone, which works
on every version; two sources for one decision could disagree.

Details settled while building v0.1:

- A repeat that arrives within 60 seconds of the last notification is a
  duplicate delivery and does nothing.
- An alert that leaves the list without being marked resolved counts as
  resolved, unless `truncatedAlerts` is above zero.
- A `resolved` notification for a group with no open episode is ignored.
- The episode ID is derived from the `groupKey` and the earliest `startsAt`,
  so a redelivered opening notification names the same episode, and a late
  copy of it after the episode closed does not open a second thread.

### Delivery

- The webhook endpoint requires a bearer token (Alertmanager's `http_config`
  can send one). Reject everything else.
- Alertmanager retries, and in HA more than one replica may deliver. Every send
  to Matrix uses a transaction ID derived from the episode and the payload's
  content, so a duplicate delivery is a no-op.
- Honour `truncatedAlerts`: say in the message that the list was cut.
- Answer the webhook only after the Matrix send succeeds or is durably queued,
  so Alertmanager's retry covers a Matrix outage.

### Reconciling

Alertmanager never replays a notification it failed to deliver, and an alert
that fires and resolves during an outage is lost. On start, and every few
minutes, the service reads `GET /api/v2/alerts/groups?receiver=<name>`:

- a firing group with no open episode gets a thread, marked "found by
  reconcile";
- an open episode whose group is gone is closed, marked "resolved (no
  notification seen)".

The API's groups carry their group labels and receiver but no `groupKey`, so
reconcile matches an episode on receiver plus group labels, which the service
stores from the webhook.

This needs read access to Alertmanager's API and is optional: without it the
service is webhook-only.

## Event format

- Thread root and updates are `m.room.message`. The `msgtype` decides whether
  phones buzz: `m.text` notifies, `m.notice` does not (tested on Element X).
  Each kind of update has a configurable type, `m.text` by default.
- Thread replies set `m.relates_to` with `rel_type: m.thread`, plus the reply
  fallback (`is_falling_back: true`, `m.in_reply_to` the root), so clients
  without thread support still show them sensibly.
- Root edits are `m.replace` events.
- Every message carries the structured data in a custom content field: the
  `groupKey`, episode ID, status, group and common labels, and the alerts with
  fingerprints, labels, annotations and times. Other bots read this field
  instead of parsing text.
- The field names share one prefix, defined in a single constant: `<prefix>.alert`
  on alert messages and `<prefix>.incident` on incident messages. Matrix
  convention is reverse-DNS of a domain the publisher controls. The constant
  is `io.github.greennosedmule.matrix-alert-threads`, after the project's home
  on GitHub. It never changes, because consumers match on it.
- A Matrix event is limited to 65,536 bytes. Cap the alerts carried in the
  field and in the text, and say when the list was cut.
- Alert text is untrusted. Escape it for `formatted_body`, never emit remote
  images or raw HTML from labels or annotations, and set `m.mentions`
  explicitly so alert text cannot ping `@room` or a user. Mentions come only
  from configuration (for example, mention these users on `critical`).

## Matrix side

- The service only sends. It never calls `/sync`, so it needs no sync token
  and no device state.
- Credentials, either of:
  - an access token for an ordinary bot user; or
  - an appservice `as_token` plus the user ID to act as (a registration with
    `url: null` is enough, since nothing needs pushing to it).
- Rooms are configured by room ID. The service joins a room it has been invited
  to and refuses to start if a configured room is encrypted.
- Routing: one room by default; optional rules map label matchers to rooms.

## State

SQLite, one file:

- `episodes`: `group_key`, receiver, episode ID, room, root event ID,
  fingerprints, status, opened and closed times, last payload hash;
- `irm_groups` and `irm_incidents` (v0.3): each IRM alert group and incident
  seen, the episode it belongs to, and the last state posted.

Losing the file loses only the ability to attach updates to old threads; the
next notification opens new ones.

## Grafana IRM relay (optional, v0.3)

For installations whose Alertmanager also pages through Grafana Cloud IRM. IRM
cannot push to a private network (its outgoing webhooks reach only public
URLs), so the service polls:

- OnCall API alert groups for the configured integration: state, and who
  acknowledged or resolved;
- Incident API `IncidentsService.QueryIncidentPreviews` for active incidents
  (`QueryIncidents` is deprecated).

It posts state changes into the matching thread. Matching relies on IRM storing
Alertmanager's raw payload, which includes the `groupKey`:

- alert group to episode: the `groupKey` in the group's alert payload. This
  only lines up when the service and IRM receive the same notifications; see
  "Alertmanager configuration".
- incident to alert group: there is no first-class field. The incident carries
  the alert group's URL as an attached context item
  (`ActivityService.QueryActivity`, kind `contextAttached`). CHECK ME against
  the live API. Incidents declared by hand have no such link; post those to the
  room without a thread.

Rules: read-only token with the least role that works (try basic Viewer plus
the OnCall "Alert Groups Reader" role); honour `Retry-After` on 429; default
poll interval 30 s. Incident declarations get their own structured field, so a
consumer can act on "incident declared".

## Alertmanager configuration (documented in the README)

Recommended: add this service as a second `webhook_configs` entry on the
receiver that already pages. It then sees exactly the groups the pager sees,
with the same `groupKey`, and routing is untouched.

Document the trap in the alternative: a new child route with `continue: true`
stops matching alerts from falling back to the root route's receiver, because
Alertmanager uses the root receiver only when no child matched. Also note that
VictoriaMetrics operator `VMAlertmanagerConfig` routes are appended after the
base config's routes and get a namespace matcher.

Confirmed by test on 2026-12-03 (Alertmanager 0.35.0, two replicas): with two
webhooks in one receiver and one of them failing on every attempt, the other
received each notification on time and once. Each webhook is retried and
recorded on its own. The failing one does raise
`alertmanager_notifications_failed_total`, so an installation that alerts on
that metric will be told when this service is down; say so in the README.

## Operations

- `/healthz`, and `/metrics` with: notifications received, Matrix sends and
  failures, open episodes, reconcile findings, IRM poll errors, last successful
  webhook time.
- Example alert rules: service down, Matrix sends failing, no webhook received
  for longer than the heartbeat interval.
- Logs never contain tokens.

## Implementation

Rust, stable toolchain, one binary. Licence: Apache-2.0.

Crates (pin the versions current when the project is created):

- `tokio` and `axum` for the webhook, health and metrics endpoints;
- `reqwest` with rustls for Matrix, Alertmanager and IRM. No Matrix SDK: the
  service makes a handful of client-server API calls and never syncs, and
  `matrix-sdk` would bring a crypto store and a sync loop it has no use for.
  The few event shapes are plain `serde` structs (see `docs/reference.md`);
- `rusqlite` with the `bundled` feature, called through
  `tokio::task::spawn_blocking`. One writer, tiny tables: no pool, no ORM;
- `serde`, `serde_json`, `toml` for payloads and the config file; secrets come
  from environment variables or files, never from the config file;
- `tracing` for logs, `prometheus` for `/metrics`, `clap` for the CLI,
  `thiserror` for error types, `sha2` for transaction IDs.

Layout (one crate; split into a workspace only if it earns it):

- `src/episodes.rs`: the state machine. Pure: it takes the stored episode and
  a notification and returns the new episode plus a list of actions (post
  root, post reply, edit root, close). No I/O, no clock; time is passed in;
- `src/webhook.rs` (HTTP), `src/matrix.rs` (send, edit, join, checks),
  `src/store.rs` (SQLite), `src/render.rs` (payload to message and to the
  structured field), `src/reconcile.rs`, `src/irm.rs`, `src/config.rs`,
  `src/main.rs`;
- `tests/`: the state machine against synthetic payload sequences (fire, join,
  partial resolve, repeat, resolve, re-fire, duplicate delivery, truncation),
  and the HTTP layer against a mock Matrix server (`wiremock`);
- `examples/`: Alertmanager snippet, container run, Kubernetes manifests with
  placeholder names, a NetworkPolicy;
- `Containerfile`: multi-stage build to a static musl binary on a minimal
  base, running as a non-root user;
- CI: `cargo fmt --check`, `cargo clippy -- -D warnings`, `cargo test`,
  `cargo deny check`, image build.

## Milestones

1. **v0.1**: webhook to threads. Episodes, root edits, idempotent sends,
   bearer-token check, single room, SQLite. Tests for the state machine.
   Build order: `cargo init` and CI; `episodes.rs` with its tests, from the
   payload shapes in `docs/reference.md`; `store.rs`; `matrix.rs` against a
   mock server; `webhook.rs` tying them together; then a run against a real
   Alertmanager and a test room.
2. **v0.2**: reconcile, metrics and health, label-to-room routing, examples.
   Built. Reconcile waits out a grace period before acting, and an episode
   it opens is adopted by the group's next notification, which brings the
   `groupKey` the API does not give.
3. **v0.3**: IRM relay. Built against a mock IRM. It lists the active alert
   groups of the configured integrations and asks by ID about one it was
   following that has left those lists; a resolve is relayed only when a
   person made it. An incident's alert group is found by scanning its
   attached context for an alert group ID or link. Not yet run against a
   live IRM with a service account token, and no real incident has been
   read: see the CHECK items in `docs/reference.md`.

Later, each needing its own design: reactions that create a silence or an IRM
acknowledgement (this needs a receive path and write credentials), and E2EE.

## Before writing code

- Done on 2026-12-02: threads were tested by hand on Element X (Android) and
  Element Web, and the design holds. Results are under "Clients" in
  `docs/reference.md`. Three things follow from them:
  - Element X needs its threads option turned on in Labs; say so in the README.
  - `m.text` notifies and `m.notice` and edits do not, so each kind of update
    gets a configurable message type. Defaults: root, alerts joining, partial
    resolve and resolve are `m.text`; a repeat only edits the root.
  - The reply fallback names the root, not the latest reply.
- Record three or four real webhook payload sequences from a test alert, then
  replace every label value, URL and hostname with synthetic ones before they
  become fixtures.

## Publishing checklist

- No real names in code, tests, fixtures, docs or commit messages. Search the
  tree for the home domain, cluster name and usernames before the first push.
- Set the commit author to a no-reply address before the first commit; history
  is public for good.
- The private deployment (manifests, secret names, the room) lives in a private
  repository, never here.
