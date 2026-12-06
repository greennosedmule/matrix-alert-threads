# Reference: the APIs this service talks to

Facts gathered on 2026-12-02 from the Alertmanager source, the Matrix
specification (v1.19), Synapse's source and Grafana's documentation. Lines
marked CHECK were not confirmed against a primary source or a live system;
confirm them before relying on them. Update this file when one is settled.

## Alertmanager

### Webhook payload (version 4)

```json
{
  "version": "4",
  "groupKey": "{}:{alertname=\"HighLatency\", namespace=\"shop\"}",
  "truncatedAlerts": 0,
  "status": "firing",
  "receiver": "pager",
  "groupLabels": {"alertname": "HighLatency", "namespace": "shop"},
  "commonLabels": {"alertname": "HighLatency", "namespace": "shop", "severity": "warning"},
  "commonAnnotations": {"summary": "p99 latency above 2s"},
  "externalURL": "https://alertmanager.example.com",
  "alerts": [
    {
      "status": "firing",
      "labels": {"alertname": "HighLatency", "namespace": "shop", "pod": "web-1", "severity": "warning"},
      "annotations": {"summary": "p99 latency above 2s"},
      "startsAt": "2026-01-01T10:00:00Z",
      "endsAt": "0001-01-01T00:00:00Z",
      "generatorURL": "https://prometheus.example.com/graph?g0.expr=...",
      "fingerprint": "c1f3a9e2b4d5f607"
    }
  ]
}
```

- Top-level `status` is `firing` while any alert in the group fires, and
  `resolved` only when none does. Individual alerts carry their own `status`.
- Since some version before 0.35 there is also a top-level `routeLabels`
  object (empty in the capture below). The service ignores it.
- `fingerprint` identifies one alert (its label set) and is stable across
  notifications. `startsAt` changes when the alert resolves and fires again.
- `truncatedAlerts` is the number cut by the receiver's `max_alerts`.
- `notification_reason` (string, top level) says why the notification was
  generated. Confirmed in Alertmanager's source on 2026-12-02
  (`notify/notify.go`, `NotifyReason.String()`); the values are
  `first notification`, `new alerts added`, `some alerts resolved`,
  `all alerts resolved`, `repeat interval elapsed` and `unknown` (`none` is
  defined but means "do not notify", so it should never arrive). The changelog
  puts its introduction at 0.32.0; CHECK that against a tag before relying on
  it. Seen live on 0.35.0 on 2026-12-03: a fire, a join, a repeat, a partial
  resolve and a resolve carried the first five values in that order (the
  fixtures in `tests/fixtures/episode`). The service passes the value through
  in the structured field and logs a warning when it disagrees with the
  fingerprint comparison, which stays the decision: it works on every version.
- Go encodes a nil map or slice as `null`. Parse the payload leniently: treat
  `null` as empty and ignore unknown fields.

- `generatorURL` is whatever the rule evaluator sends and need not be a valid
  URL: vmalert without an external URL configured sent `http:/explore?left=…`
  with raw quotes and braces. `externalURL` may be an internal `http://`
  address. Link only what starts with `http://` or `https://`.

### Grouping and timing

- `groupKey` is `<route key>:<group labels>`, where the route key is the chain
  of route matchers from the root. Under a child route it looks like
  `{}/{alertname="X"}:{alertname="X", namespace="y"}`. It contains no timestamp or counter, so it
  is identical every time that group fires, and it changes if the route's
  matchers are edited.
- A new alert joining a firing group does not send at once: it goes out at the
  next `group_interval` tick, as `status: firing` with every current alert.
- When some alerts in a group resolve and others still fire, the notification
  is `status: firing`, with the resolved alerts marked individually (only when
  `send_resolved` is true, which is the default for webhooks).
- A `repeat_interval` re-send looks the same as any other firing notification;
  the receiver can tell only by comparing the fingerprint set with the last one.

### Delivery

- A failed send is retried with backoff for about one `group_interval`, then
  tried again at each later tick with the group's current state.
- Nothing is replayed after a long outage: an alert that fires and resolves
  while the receiver is down is never delivered.
- A 5xx response and a connection error are retried; every other status,
  429 included, is final (confirmed in `notify/util.go` `Retrier.Check` and
  `notify/webhook/webhook.go` on 2026-12-02: the webhook notifier sets no
  extra retry codes). So answer 5xx when the Matrix send failed and should be
  retried, and 4xx only for a bad request or a bad token.
- `webhook_configs` has a `timeout` (since 0.28.0), default 0s, meaning none
  beyond the notification's own deadline. The service still answers within
  seconds: it gives up on a rate-limited Matrix send after a few short waits.
- Webhooks in one receiver are independent: with one failing on every
  attempt, the other received each notification on time and once (tested
  2026-12-03 on 0.35.0 with two replicas). The failures count in
  `alertmanager_notifications_failed_total`.
- There is no idempotency header. Retries after a lost response, and more than
  one Alertmanager replica, can deliver the same notification twice.
- `http_config.authorization` (type and `credentials` or `credentials_file`)
  makes Alertmanager send a bearer token to the webhook.

### Routing trap (for the README)

A child route is tried before its parent's receiver, and the parent's receiver
is used only when no child matched. `continue: true` on a child only lets later
siblings match too. So adding a child route for this service removes the
matching alerts from the root receiver. The safe configuration is a second
`webhook_configs` entry on the receiver that already gets the alerts.

### API v2 (for reconcile)

- `GET /api/v2/alerts/groups` with optional `receiver` (an anchored regular
  expression), `filter`, `active`, `silenced`, `inhibited`.
- Each group has `labels` (the group labels), `receiver.name` and `alerts`.
  There is no `groupKey` in the response.
- Each alert has `fingerprint`, `labels`, `annotations`, `startsAt`, `endsAt`,
  `updatedAt` and `status` with `state` (`active`, `suppressed`,
  `unprocessed`), `silencedBy` and `inhibitedBy`.
- Resolved alerts are not returned: a resolve shows only as an absence.
- The VictoriaMetrics operator renames receivers that come from a
  `VMAlertmanagerConfig` to `<namespace>-<name>-<receiver>`.

## Matrix client-server API

All calls send `Authorization: Bearer <token>`. An appservice token acts as a
user in its namespace by adding `?user_id=@bot:example.com` to every call.

| Purpose | Call |
| --- | --- |
| Who am I | `GET /_matrix/client/v3/account/whoami` |
| Join a room after an invite | `POST /_matrix/client/v3/join/{roomId}` with `{}` |
| Is the room encrypted | `GET /_matrix/client/v3/rooms/{roomId}/state/m.room.encryption/` (404 `M_NOT_FOUND` means no) |
| Send a message | `PUT /_matrix/client/v3/rooms/{roomId}/send/m.room.message/{txnId}` returns `{"event_id": "$..."}` |
| Show as online (optional) | `PUT /_matrix/client/v3/presence/{userId}/status` with `{"presence": "online"}` or `"offline"` |

- Room IDs and event IDs must be percent-encoded in the path (`!`, `$`, `:`).
- Presence set this way does not last, because the server expects a client
  that syncs. Synapse 1.165 kept a user online for between 60 and 90 seconds
  after one call, so the service repeats it every 30 seconds. CHECK other
  homeservers.
- A `429` carries `M_LIMIT_EXCEEDED` and `retry_after_ms`; wait and retry.
- The server deduplicates a repeated `txnId` from the same client. CHECK how
  that is scoped for an appservice token with no device. Do not depend on it:
  the store records each send's content hash and resulting event ID, and the
  service checks there first.
- An event is limited to 65,536 bytes in total.

### Thread root

```json
{
  "msgtype": "m.text",
  "body": "FIRING HighLatency (shop): p99 latency above 2s",
  "format": "org.matrix.custom.html",
  "formatted_body": "<strong>FIRING</strong> HighLatency (shop): p99 latency above 2s",
  "m.mentions": {},
  "io.github.greennosedmule.matrix-alert-threads.alert": {"...": "structured data"}
}
```

- `m.text`, not `m.notice`: the default push rules silence notices in many
  clients.
- `m.mentions: {}` states that nobody is mentioned, so text inside an alert
  cannot ping. To mention, list `user_ids` (or `"room": true`) from
  configuration only.
- `formatted_body` accepts a limited set of HTML tags. Escape every value that
  came from an alert before putting it in, and emit no `img` tags.

### Reply in the thread

```json
{
  "msgtype": "m.text",
  "body": "2 more alerts joined",
  "m.mentions": {},
  "m.relates_to": {
    "rel_type": "m.thread",
    "event_id": "$root",
    "is_falling_back": true,
    "m.in_reply_to": {"event_id": "$root"}
  }
}
```

`is_falling_back: true` with `m.in_reply_to` makes clients without thread
support show the message as a reply, with a quote of the `m.in_reply_to`
event. The specification suggests naming the most recent event in the thread.
This service names the root instead, on purpose: in a client without threads
every update then quotes the alert it belongs to, where the spec's choice
quotes the previous update and says nothing about which alert it is (seen on
Element X Android with threads off, 2026-12-02).

### Edit of the root

```json
{
  "msgtype": "m.text",
  "body": "* RESOLVED HighLatency (shop) after 14m",
  "m.new_content": {
    "msgtype": "m.text",
    "body": "RESOLVED HighLatency (shop) after 14m",
    "m.mentions": {},
    "io.github.greennosedmule.matrix-alert-threads.alert": {"...": "structured data"}
  },
  "m.relates_to": {"rel_type": "m.replace", "event_id": "$root"}
}
```

- The replacement is the whole of `m.new_content`; the outer `body` is only a
  fallback for clients that do not understand edits.
- An edit must target the original event, never another edit, and cannot
  change the event's relations.
- Consumers that read the structured field should read it from the latest
  edit's `m.new_content` when they want current state, and from the original
  event when they want the state at opening.

### The structured field

Every message about an alert carries `io.github.greennosedmule.matrix-alert-threads.alert` (the IRM
relay's messages carry another field instead; see "What the relay posts"). On an edit it is inside
`m.new_content` only. Layout version 1:

```json
{
  "version": 1,
  "event": "opened",
  "origin": "webhook",
  "episode_id": "3f6c0a9d1e2b4c57",
  "group_key": "{}:{alertname=\"HighLatency\", namespace=\"shop\"}",
  "receiver": "pager",
  "status": "firing",
  "opened_at": "2026-01-01T10:00:00Z",
  "closed_at": null,
  "firing": 2,
  "resolved": 0,
  "group_labels": {"alertname": "HighLatency", "namespace": "shop"},
  "common_labels": {"alertname": "HighLatency", "namespace": "shop"},
  "common_annotations": {"summary": "p99 latency above 2s"},
  "external_url": "https://alertmanager.example.com",
  "notification_reason": "first notification",
  "changed": [],
  "alerts": [
    {
      "fingerprint": "c1f3a9e2b4d5f607",
      "status": "firing",
      "labels": {"alertname": "HighLatency", "namespace": "shop", "pod": "web-1"},
      "annotations": {"summary": "p99 latency above 2s"},
      "starts_at": "2026-01-01T10:00:00Z",
      "ends_at": "0001-01-01T00:00:00Z",
      "generator_url": "https://prometheus.example.com/graph?g0.expr=..."
    }
  ],
  "truncated_alerts": 0,
  "omitted_alerts": 0
}
```

- `event` is `opened` on the root, `joined`, `partly_resolved` or `resolved`
  on a thread reply, and `updated` on an edit of the root.
- `origin` is `webhook` for a message caused by a notification, and
  `reconcile` for one the service made after finding, in Alertmanager's API,
  a firing group it had no thread for or an open thread whose group was gone.
  A reconcile message has no `group_key` if no notification has arrived yet,
  an empty `alerts` list when it closes an episode, and times that are when
  the service noticed.
- `status`, `firing` and `resolved` describe the episode: its state, and how
  many fingerprints are firing and have stopped. `opened_at` and `closed_at`
  are when the service received the opening and the resolving notification.
- `changed` lists the fingerprints a reply is about. Those alerts lead
  `alerts`, then the firing ones, then the resolved ones.
- `alerts` is the notification's list. `truncated_alerts` is how many
  Alertmanager left out (`max_alerts`); `omitted_alerts` is how many the
  service left out to keep the event's content under 48,000 bytes.
  Annotation values are cut to 2,048 characters, ending in `…`.
- `episode_id` is the first 16 hex digits of SHA-256 over the `groupKey`, a
  zero byte and the earliest `startsAt` among the opening notification's
  firing alerts. A redelivered opening notification therefore names the same
  episode.
- `notification_reason` is `null` when Alertmanager sent none.

### Credentials

- An ordinary bot user's access token works for everything above.
- An appservice registration with `url: null` is enough for a service that
  only sends: Synapse pushes nothing to it. Its users must first be created
  with `POST /_matrix/client/v3/register`, body
  `{"type": "m.login.application_service", "username": "<localpart>", "inhibit_login": true}`.
  `inhibit_login` is required on servers that delegate login to Matrix
  Authentication Service.
- Room version 12 gives a room's creator power that cannot be removed. This
  service never creates rooms, so that stays the administrator's choice.

### Clients

Tested on 2026-12-02 with Element X on Android and Element Web, against
Synapse 1.165 in an unencrypted room of version 12, sending as an ordinary bot
user:

- Element X shows threads properly only with the threads option under
  Settings, Labs turned on. Then the room timeline shows each root with a
  "N replies" line and its latest reply, and the thread opens as its own view.
  The README must tell users to turn it on.
- With the option off, Element X shows every thread message inline in the
  room, labelled "Thread", with a quote of its `m.in_reply_to` event. A reply
  sent from it with "Reply in thread" is still stored as a thread message.
- Notifications on the phone, with default settings:
  - an `m.text` root notifies;
  - an `m.text` thread reply notifies, whether or not the user has taken part
    in that thread, with the Labs option on or off (the failure reported in
    element-x-android #8001 did not occur);
  - `m.notice`, as a root or as a thread reply, is silent;
  - an edit (`m.replace`) is silent, and the root shows the new text with an
    "(edited)" marker;
  - a message that mentions the user notifies, but looks and sounds the same
    as any other.
- No notification reaches the phone while the same account has the room open
  in Element Web: the message is read at once.
- Not tested: iOS, encrypted rooms, the "mentions and keywords only" room
  setting, and an appservice token as the sender.

What this means for the design: the message type is the volume control.
Updates worth a buzz (root, alerts joining, resolve) are `m.text`; updates
that are not (a repeat) are an edit or an `m.notice`.

## Grafana Cloud IRM (v0.3)

IRM's outgoing webhooks reach only public URLs, so a service on a private
network polls. Items marked CHECK are from documentation and the archived
open-source OnCall repository and have not been seen from a live API; the
rest was read from a Grafana Cloud stack in December 2026. The relay parses
all of it leniently: a missing field loses a detail, not the pass.

### OnCall API

- Base URL is the OnCall API endpoint shown under IRM's settings, not the
  stack URL. Send `Authorization: Bearer <service account token>` and
  `X-Grafana-URL: https://<stack>.grafana.net` (confirmed with a service
  account token holding "Alert Groups Reader", a user reader role and
  "Incident Access", and no basic role).
- `GET /api/v1/alert_groups` filters by `integration_id`, `state` and `id`,
  and answers `{"next": <url or null>, "results": [...]}`. Limit: 300
  requests per minute per key (CHECK).
- An alert group has `id`, `integration_id`, `alerts_count`, `state`,
  `created_at`, `resolved_at`, `title`, `permalinks.web` and `labels`
  (seen). `state` is `new`, `acknowledged`, `silenced` or `resolved`; IRM's
  newer API and its screens say `firing` for `new`, and the relay accepts
  both.
- `acknowledged_by` and `resolved_by` name a user by ID, and are null when
  nobody did it: a group resolved by Alertmanager's own resolve has
  `resolved_by` null (seen), and one a person resolved names them (seen in a
  live run: the relay posted the resolve with its author).
- `GET /api/v1/users/<id>` gives `username`, among `email`, `role`,
  `teams` and others (seen; the relay reads only the name).
- `GET /api/v1/alerts/?alert_group_id=<id>` returns each alert's `payload`,
  the raw body IRM received. For an Alertmanager integration it is the whole
  webhook payload: `groupKey`, `groupLabels`, `commonLabels`, `receiver`,
  `notification_reason` and the rest (seen). Each alert has `id`,
  `alert_group_id`, `created_at` and `payload`. That is the join to an
  episode.
- The public alert-group object has no field naming its incident (CHECK).
- Declaring an incident from an alert group does not change the group's
  state, and the internal API's `grafana_incident_id` on the group stayed
  null (seen), so the activity list is the only link.
- IRM starts a new alert group for a group that fires again after resolving,
  so alert groups and episodes pair up one to one; the relay tells them
  apart by creation time.
- Reading alert groups needs the `alert-groups:read` permission.

### Incident API

- `POST https://<stack>.grafana.net/api/plugins/grafana-irm-app/resources/api/v1/<Service>.<Method>`
  with `Authorization: Bearer <service account token>` and a JSON body. It is
  RPC over POST: the queries below change nothing.
- `IncidentsService.QueryIncidentPreviews` with
  `{"query": {"limit": 100, "orderDirection": "DESC"}}` answers
  `{"cursor": {"hasMore", "nextValue"}, "incidentPreviews": [...], "query": {...}}`
  (seen, with an empty list). `QueryIncidents` is deprecated. Setting
  `queryString` makes the other query fields ignored.
- A preview has `incidentID` (a string, `"1"` for a stack's first),
  `title`, `status` (`active` seen; `resolved` is CHECK), `severityLabel`
  (`"Minor"`), `isDrill`, `slug`, `createdTime`, `modifiedTime`,
  `closedTime` and more (seen).
- `ActivityService.QueryActivity` with `incidentID` and
  `activityKind: ["contextAttached"]` lists an incident's attached links. An
  incident declared from an alert group carries that group there: an item
  with `activityKind: "contextAttached"`, `url` set to the alert group's
  page (`…/a/grafana-irm-app/alert-groups/<id>`) and
  `fieldValues.contextType: "genericURL"` (seen). The relay looks for such a
  link, or an `alertGroupID` field, anywhere in the answer. Incidents declared by
  hand have no such link. An unknown incident answers 404 with
  `"code": "incidents.not_found"` (seen).
- An incident's page is `https://<stack>.grafana.net/a/grafana-irm-app/incidents/<id>`
  (CHECK), and an alert group's is its `permalinks.web`.
- No read rate limit is documented; a 429 with `Retry-After` exists. Private
  incidents return `common.forbidden` unless the account has a role in them.
- Incidents have no fine-grained access control yet: reads depend on the
  account's basic role.

### What the relay posts

An IRM state change is a thread reply carrying
`io.github.greennosedmule.matrix-alert-threads.irm`, and no `.alert` field:

```json
{
  "version": 1,
  "event": "acknowledged",
  "seq": 1,
  "episode_id": "3f6c0a9d1e2b4c57",
  "group_key": "{}:{alertname=\"HighLatency\", namespace=\"shop\"}",
  "alert_group_id": "IABCDEFGH1234",
  "state": "acknowledged",
  "by": "alice",
  "url": "https://example.grafana.net/a/grafana-irm-app/alert-groups/IABCDEFGH1234"
}
```

- `event` is `acknowledged`, `unacknowledged`, `silenced`, `unsilenced`,
  `resolved` or `reopened`. `state` is the alert group's state after it:
  `firing`, `acknowledged`, `silenced` or `resolved`.
- `seq` counts the changes relayed for the alert group, from 1.
- `by` is the user's name, or null when IRM named nobody or the name could
  not be read.

An incident message carries `io.github.greennosedmule.matrix-alert-threads.incident`:

```json
{
  "version": 1,
  "event": "declared",
  "incident_id": "42",
  "title": "Shop is down",
  "severity": "critical",
  "status": "active",
  "is_drill": false,
  "url": "https://example.grafana.net/a/grafana-irm-app/incidents/42",
  "episode_id": "3f6c0a9d1e2b4c57",
  "alert_group_id": "IABCDEFGH1234"
}
```

- `event` is `declared` or `resolved`.
- `episode_id` is the episode whose thread the message is in, or null for an
  incident that belongs to none; that message is not in a thread, and its
  `resolved` message is a reply under it.
- `alert_group_id` is the alert group the incident was declared from, or
  null. It is set on `declared` only.

## Prior art

Read for ideas; copy no code from AGPL or GPL projects into this
Apache-2.0 repository.

- `awesome-it/maubot-alerts` (AGPL-3.0): per-group state and one message
  edited in place, acknowledge by reaction. No threads.
- `metio/matrix-alertmanager-receiver` (GPL-3.0): stateless, templated
  messages. Good configuration and templating ideas.
- `matrix-org/matrix-hookshot` (Apache-2.0): stores the raw webhook payload in
  `uk.half-shot.hookshot.webhook_data`, the same idea as this project's
  structured field. Its issue #959 is the reason for the reply fallback above.
