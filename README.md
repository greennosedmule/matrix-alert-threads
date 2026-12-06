# matrix-alert-threads

Posts Prometheus Alertmanager notifications into a Matrix room as threads: one
thread per alert-group episode, kept up to date as alerts join, repeat and
resolve.

**Status: v0.3, new and lightly used.** Threads from the webhook,
reconciling with Alertmanager's API, metrics, room routing and the Grafana
Cloud IRM relay are built and tested, against mock servers and in runs
against Alertmanager 0.35, Synapse 1.165 and Grafana Cloud IRM. The design
is in [PLAN.md](PLAN.md). [docs/reference.md](docs/reference.md) holds the API
facts the code depends on, and says which are still unconfirmed.

## Why

Existing Alertmanager-to-Matrix receivers send one message per notification,
so a flapping alert fills a room and a resolve lands far from the alert it
closes. This service keeps state per alert group, so everything about one
episode stays in one thread, and other bots can read the alert as structured
data from the event.

## What it does

- The first `firing` notification for an alert group opens a thread.
- Alerts joining the group, and alerts resolving while others still fire, are
  posted in the thread, and the root message is edited to show the current
  state.
- A `repeat_interval` re-send only edits the root, which notifies nobody.
- The `resolved` notification is posted in the thread and the root is edited
  to show how long the group fired. The next time the group fires, it gets a
  new thread.
- Duplicate deliveries (retries, or more than one Alertmanager replica) send
  nothing twice.
- Optionally it reconciles with Alertmanager's API, so a notification lost
  while the service or the homeserver was down still gets its thread, and a
  thread whose resolve was lost still gets closed.
- Alert groups can be routed to different rooms by label.
- Optionally it relays Grafana Cloud IRM into the same threads: who
  acknowledged, silenced or resolved the alert group, and incidents declared
  from it.
- Every message carries the alert as structured data in a custom content
  field, described in [docs/reference.md](docs/reference.md).

It only sends. It never reads the room, creates no rooms, and writes nothing
to Alertmanager or IRM: reconcile and the IRM relay only read.

## Running it

Build with `cargo build --release`; the binary is
`target/release/matrix-alert-threads`.

1. Create a Matrix user for the bot and get an access token for it. Create a
   room with encryption off and invite the bot. The service joins on start
   and refuses to start if the room is encrypted.
2. Write a config file: see [examples/config.toml](examples/config.toml).
3. Put the two tokens in the environment, or in files named by the same
   variables with `_FILE` appended. They are never read from the config file.

   | Variable | What |
   | --- | --- |
   | `MATRIX_ALERT_THREADS_WEBHOOK_TOKEN` | Bearer token Alertmanager must send |
   | `MATRIX_ALERT_THREADS_MATRIX_TOKEN` | The bot's Matrix access token |

4. Start it: `matrix-alert-threads --config config.toml`.
5. Point Alertmanager at `http://<host>:8080/webhook/alertmanager`, as in
   [examples/alertmanager.yml](examples/alertmanager.yml).

`GET /healthz` answers `ok` while the process is up, and `GET /metrics`
serves Prometheus metrics. Neither needs the token, so keep the port off
the public network.

### Container

Each release is published as
`ghcr.io/greennosedmule/matrix-alert-threads:<version>`, for example `:0.3.2`.
There is no `latest` tag: pin a version.

```
podman run --rm -p 8080:8080 \
  -v ./config.toml:/etc/matrix-alert-threads/config.toml:ro \
  -v matrix-alert-threads-data:/data \
  -e MATRIX_ALERT_THREADS_WEBHOOK_TOKEN -e MATRIX_ALERT_THREADS_MATRIX_TOKEN \
  ghcr.io/greennosedmule/matrix-alert-threads:0.3.2
```

To build it yourself: `podman build -t matrix-alert-threads -f Containerfile .`

Set `database = "/data/state.db"` in the config. The image holds only the
static binary and a CA bundle and runs as user 65532, so the volume must be
writable by that user. [examples/kubernetes](examples/kubernetes) has
manifests with a NetworkPolicy.

### Reconcile

Alertmanager never replays a notification it could not deliver. With an
`[alertmanager]` section in the config, the service reads the firing groups
of its receivers on start and every few minutes, and:

- opens a thread, marked "found by reconcile", for a firing group that has
  none;
- closes a thread whose group is gone, saying no resolve notification
  arrived.

A difference must stand for `grace_secs` (two minutes by default) before it
is acted on, so a group still inside its `group_wait` is left to the webhook.
A thread opened this way is picked up by the group's next notification. If
Alertmanager's API cannot be read, nothing is changed. Alerts that fired and
resolved entirely during an outage are not recovered: the API no longer
lists them.

### Grafana Cloud IRM

For an installation whose Alertmanager also pages through Grafana Cloud IRM.
IRM cannot call a service on a private network, so with an `[irm]` section
the service polls it, every 30 seconds by default, and posts in the thread:

- "Acknowledged in IRM by …", and the same for silenced, resolved by a
  person, and each of those taken back. A resolve that IRM made itself,
  because Alertmanager's resolve reached it, is not repeated;
- "Incident declared" and "Incident resolved" for an incident declared from
  the alert group. An incident declared by hand has no alert group, and goes
  to `matrix.room` as a message of its own.

An IRM alert group is matched to a thread by the `groupKey` of the
notification IRM stored. That only lines up when IRM and this service get
the same notifications: make both webhooks of one receiver, as under
[Alertmanager](#alertmanager).

Put a Grafana service account token in `MATRIX_ALERT_THREADS_IRM_TOKEN`. It
needs to read alert groups, users and incidents, and nothing more. See
[examples/config.toml](examples/config.toml) for the section.

### Rooms

Everything goes to `matrix.room` unless a `[[routes]]` entry matches the
group's labels; see [examples/config.toml](examples/config.toml). An episode
stays in the room its thread was opened in. Every room is checked on start.

### Presence

The service never syncs, so a homeserver shows the bot as offline. With
`presence = true` under `[matrix]` it tells the homeserver every 30 seconds
that the bot is online, and says "offline" when it shuts down. If the
process dies instead, the homeserver drops the bot to offline within a
minute or two. Homeservers with presence turned off ignore this.

### Metrics

| Metric | Meaning |
| --- | --- |
| `matrix_alert_threads_notifications_total{outcome}` | Webhook requests: `handled`, `ignored` (duplicates and the like), `rejected` (bad token or body), `failed` (answered 5xx) |
| `matrix_alert_threads_matrix_sends_total` | Messages sent |
| `matrix_alert_threads_matrix_send_failures_total` | Sends that failed |
| `matrix_alert_threads_open_episodes` | Threads currently open |
| `matrix_alert_threads_reconcile_findings_total{kind}` | Repairs made: `missing_thread`, `unseen_resolve` |
| `matrix_alert_threads_reconcile_errors_total` | Reconcile passes that failed |
| `matrix_alert_threads_irm_relayed_total{kind}` | IRM changes posted: `acknowledged`, `silenced`, `resolved`, `incident_declared` and so on |
| `matrix_alert_threads_irm_errors_total` | IRM passes that failed |
| `matrix_alert_threads_last_webhook_timestamp_seconds` | When Alertmanager last reached the webhook |

[examples/alert-rules.yml](examples/alert-rules.yml) has rules for the
service being down, sends failing and the webhook going quiet.

### Alertmanager

Add the service as a second `webhook_configs` entry on the receiver that
already gets the alerts. It then sees exactly the groups that receiver sees.

Do not give it a child route of its own. A child route that matches takes the
alerts away from the parent route's receiver, and `continue: true` does not
change that: it only lets later sibling routes match too.

The webhook answers 200 once the messages are in Matrix and the state is
saved, and 5xx when Matrix could not be reached, so Alertmanager's retry
covers a homeserver outage.

If the service is down or keeps answering 5xx, Alertmanager counts each
attempt in `alertmanager_notifications_failed_total`. An installation that
alerts on that metric (the common `AlertmanagerFailedToSendAlerts` rule) is
told through its other receivers. The other webhooks on the same receiver are
not delayed.

At `--log-level trace` the service logs each webhook body, which is how to
capture a payload for a bug report. Dependencies never log above `info`, so
tokens stay out of the log at every level.

### Clients

- Element X shows threads properly only with the threads option under
  Settings, Labs turned on. Without it every update appears in the room
  timeline as a reply quoting the alert.
- `m.text` messages notify phones under default settings; `m.notice` messages
  and edits do not. The `[messages]` section of the config sets the type of
  each kind of update, so you choose which ones buzz. IRM state changes are
  `m.notice` unless you change them.

## Development

```
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

## Licence

Apache-2.0. See [LICENSE](LICENSE).
