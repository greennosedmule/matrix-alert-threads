# matrix-alert-threads

Posts Prometheus Alertmanager notifications into a Matrix room as threads: one
thread per alert-group episode, kept up to date as alerts join, repeat and
resolve.

**Status: v0.1 in development.** The webhook-to-threads path is built and
tested, against a mock homeserver and in a run against Alertmanager 0.35 and
Synapse 1.165. Reconciling with Alertmanager's API, metrics,
room routing and the Grafana Cloud IRM relay are planned: see
[PLAN.md](PLAN.md). [docs/reference.md](docs/reference.md) holds the API facts
the code depends on.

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
- Every message carries the alert as structured data in a custom content
  field, described in [docs/reference.md](docs/reference.md).

It only sends. It never reads the room, creates no rooms, and writes nothing
to Alertmanager.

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

`GET /healthz` answers `ok` while the process is up.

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
  each kind of update, so you choose which ones buzz.

## Development

```
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

## Licence

Apache-2.0. See [LICENSE](LICENSE).
