//! The episode state machine.
//!
//! Pure: no I/O, no clock, no randomness. `step` takes the stored episode for
//! a `groupKey` (if any), a notification and the current time, and returns the
//! new episode plus the messages to send. Every behaviour decision lives here
//! so it can be tested without a network.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};

pub type Labels = BTreeMap<String, String>;

/// A repeat that arrives sooner than this after the last notification is a
/// duplicate delivery (a second Alertmanager replica, or a retry after a lost
/// response), not a `repeat_interval` re-send. Without the gap every
/// duplicate would edit the root a second time.
pub const DUPLICATE_WINDOW_SECS: i64 = 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Firing,
    Resolved,
}

/// Alertmanager's webhook payload, version 4. Unknown fields are ignored and
/// missing ones default, so a newer Alertmanager does not break parsing.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Notification {
    pub group_key: String,
    pub status: Status,
    #[serde(default)]
    pub receiver: String,
    #[serde(default, deserialize_with = "null_default")]
    pub group_labels: Labels,
    #[serde(default, deserialize_with = "null_default")]
    pub common_labels: Labels,
    #[serde(default, deserialize_with = "null_default")]
    pub common_annotations: Labels,
    #[serde(default, rename = "externalURL")]
    pub external_url: String,
    #[serde(default)]
    pub truncated_alerts: u64,
    /// Sent by Alertmanager 0.32 and later. Carried through to consumers but
    /// not used for decisions: the fingerprint comparison below works on
    /// every version, and two sources of truth could disagree.
    #[serde(default, rename = "notification_reason")]
    pub notification_reason: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub alerts: Vec<Alert>,
    /// Not part of the payload: where this notification came from. Only the
    /// renderer reads it, to say so in the message.
    #[serde(skip)]
    pub origin: Origin,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Origin {
    /// Delivered by Alertmanager to the webhook.
    #[default]
    Webhook,
    /// Built by reconcile from Alertmanager's API, because the notification
    /// it stands for never arrived.
    Reconcile,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Alert {
    pub status: Status,
    pub fingerprint: String,
    #[serde(default, deserialize_with = "null_default")]
    pub labels: Labels,
    #[serde(default, deserialize_with = "null_default")]
    pub annotations: Labels,
    #[serde(default)]
    pub starts_at: String,
    #[serde(default)]
    pub ends_at: String,
    #[serde(default, rename = "generatorURL")]
    pub generator_url: String,
}

/// Go encodes a nil map or slice as `null`; treat that as empty.
fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// One run of an alert group from its first firing notification to its
/// resolve. Times are Unix seconds, taken from the service's clock when the
/// notification arrived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Episode {
    pub id: String,
    pub group_key: String,
    pub receiver: String,
    pub group_labels: Labels,
    pub opened_at: i64,
    pub last_seen: i64,
    pub closed_at: Option<i64>,
    /// Fingerprints believed to be firing now.
    pub firing: BTreeSet<String>,
    /// Fingerprints that fired in this episode and have stopped.
    pub resolved: BTreeSet<String>,
}

impl Episode {
    pub fn is_open(&self) -> bool {
        self.closed_at.is_none()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    /// These fingerprints started firing.
    Joined(Vec<String>),
    /// These fingerprints stopped while others still fire.
    PartlyResolved(Vec<String>),
    /// The whole group resolved.
    Resolved,
}

/// What to send, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    PostRoot,
    Reply(Reply),
    EditRoot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ignored {
    /// A resolve for a group with no open episode: there is no thread to put
    /// it in (the state was lost, or the episode opened during an outage).
    ResolvedWithoutEpisode,
    /// A late copy of the notification that opened an episode which has since
    /// closed. Opening a second thread for it would be a false alarm.
    StaleDuplicate,
    /// A repeat inside `DUPLICATE_WINDOW_SECS`.
    Duplicate,
    /// A `firing` notification that lists no firing alert.
    NoFiringAlerts,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Ignored(Ignored),
    Update {
        episode: Episode,
        actions: Vec<Action>,
    },
}

/// `latest` is the most recent episode stored for this notification's
/// `groupKey`, open or closed.
pub fn step(latest: Option<&Episode>, n: &Notification, now: i64) -> Outcome {
    let open = latest.filter(|e| e.is_open());
    match (open, n.status) {
        (None, Status::Resolved) => Outcome::Ignored(Ignored::ResolvedWithoutEpisode),
        (None, Status::Firing) => open_episode(latest, n, now),
        (Some(e), Status::Resolved) => close_episode(e, n, now),
        (Some(e), Status::Firing) => update_episode(e, n, now),
    }
}

fn with_status(n: &Notification, status: Status) -> BTreeSet<String> {
    n.alerts
        .iter()
        .filter(|a| a.status == status)
        .map(|a| a.fingerprint.clone())
        .collect()
}

/// The ID is derived from the payload, not generated, so that a second
/// delivery of the opening notification names the same episode: a retry after
/// a crash between the Matrix send and the save then reuses the root's
/// transaction ID instead of opening a second thread. `startsAt` changes
/// every time an alert fires again, which keeps episodes of one group apart.
pub fn episode_id(n: &Notification) -> String {
    let first_start = n
        .alerts
        .iter()
        .filter(|a| a.status == Status::Firing)
        .map(|a| a.starts_at.as_str())
        .min()
        .unwrap_or("");
    let mut h = Sha256::new();
    if n.group_key.is_empty() {
        // A group found by reconcile has no groupKey (Alertmanager's API
        // does not give one), so the receiver and group labels stand in.
        // Without them every such group starting in the same second would
        // share an ID.
        h.update(b"reconcile\0");
        h.update(n.receiver.as_bytes());
        for (k, v) in &n.group_labels {
            h.update([0]);
            h.update(k.as_bytes());
            h.update([0]);
            h.update(v.as_bytes());
        }
    } else {
        h.update(n.group_key.as_bytes());
    }
    h.update([0]);
    h.update(first_start.as_bytes());
    h.finalize()[..8]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn open_episode(latest: Option<&Episode>, n: &Notification, now: i64) -> Outcome {
    let firing = with_status(n, Status::Firing);
    if firing.is_empty() {
        return Outcome::Ignored(Ignored::NoFiringAlerts);
    }
    let id = episode_id(n);
    if latest.is_some_and(|e| e.id == id) {
        return Outcome::Ignored(Ignored::StaleDuplicate);
    }
    Outcome::Update {
        episode: Episode {
            id,
            group_key: n.group_key.clone(),
            receiver: n.receiver.clone(),
            group_labels: n.group_labels.clone(),
            opened_at: now,
            last_seen: now,
            closed_at: None,
            firing,
            resolved: BTreeSet::new(),
        },
        actions: vec![Action::PostRoot],
    }
}

/// An episode opened by reconcile has no `groupKey` until the first webhook
/// notification for its group arrives and names it.
fn adopt(episode: &mut Episode, n: &Notification) {
    if episode.group_key.is_empty() {
        episode.group_key = n.group_key.clone();
    }
}

fn close_episode(e: &Episode, n: &Notification, now: i64) -> Outcome {
    let mut episode = e.clone();
    adopt(&mut episode, n);
    let mut resolved = std::mem::take(&mut episode.firing);
    resolved.extend(n.alerts.iter().map(|a| a.fingerprint.clone()));
    episode.resolved.extend(resolved);
    episode.last_seen = now;
    episode.closed_at = Some(now);
    Outcome::Update {
        episode,
        actions: vec![Action::Reply(Reply::Resolved), Action::EditRoot],
    }
}

fn update_episode(e: &Episode, n: &Notification, now: i64) -> Outcome {
    let now_firing = with_status(n, Status::Firing);
    if now_firing.is_empty() {
        return Outcome::Ignored(Ignored::NoFiringAlerts);
    }
    let now_resolved = with_status(n, Status::Resolved);

    let joined: Vec<String> = now_firing.difference(&e.firing).cloned().collect();
    // An alert we knew that is in neither list has stopped without being
    // reported (`send_resolved: false`), unless Alertmanager cut the list
    // with `max_alerts`: then its absence says nothing and it stays.
    let ended: Vec<String> = e
        .firing
        .iter()
        .filter(|fp| !now_firing.contains(*fp))
        .filter(|fp| now_resolved.contains(*fp) || n.truncated_alerts == 0)
        .cloned()
        .collect();

    if joined.is_empty() && ended.is_empty() {
        // The first notification for a reconciled episode is never a
        // duplicate: it brings the groupKey, which must be saved.
        if now - e.last_seen < DUPLICATE_WINDOW_SECS && !e.group_key.is_empty() {
            return Outcome::Ignored(Ignored::Duplicate);
        }
        let mut episode = e.clone();
        adopt(&mut episode, n);
        episode.last_seen = now;
        return Outcome::Update {
            episode,
            actions: vec![Action::EditRoot],
        };
    }

    let mut episode = e.clone();
    adopt(&mut episode, n);
    for fp in &ended {
        episode.firing.remove(fp);
        episode.resolved.insert(fp.clone());
    }
    for fp in &now_firing {
        episode.resolved.remove(fp);
        episode.firing.insert(fp.clone());
    }
    episode.last_seen = now;

    let mut actions = Vec::new();
    if !joined.is_empty() {
        actions.push(Action::Reply(Reply::Joined(joined)));
    }
    if !ended.is_empty() {
        actions.push(Action::Reply(Reply::PartlyResolved(ended)));
    }
    actions.push(Action::EditRoot);
    Outcome::Update { episode, actions }
}

/// Whether Alertmanager's `notification_reason` matches what the fingerprint
/// comparison decided. `None` when the reason is one this version does not
/// know. The comparison stays the decision; a disagreement is only worth a
/// log line, because it means the service's picture of the group has drifted
/// from Alertmanager's (lost state, a missed notification) or a new
/// Alertmanager changed what a reason means.
pub fn reason_agrees(reason: &str, actions: &[Action]) -> Option<bool> {
    let has = |wanted: fn(&Action) -> bool| actions.iter().any(wanted);
    Some(match reason {
        "first notification" => has(|a| matches!(a, Action::PostRoot)),
        // One notification can carry joins and resolves but only one reason,
        // so each of these two accepts the other alongside it.
        "new alerts added" => has(|a| matches!(a, Action::Reply(Reply::Joined(_)))),
        "some alerts resolved" => has(|a| matches!(a, Action::Reply(Reply::PartlyResolved(_)))),
        "all alerts resolved" => has(|a| matches!(a, Action::Reply(Reply::Resolved))),
        "repeat interval elapsed" => actions == [Action::EditRoot],
        _ => return None,
    })
}

/// Sends alert groups whose labels match to a room other than the default.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub room: String,
    /// Label names and the exact values they must have.
    #[serde(rename = "match")]
    pub matchers: Labels,
}

/// The room a new episode's thread goes to: the first route whose labels all
/// match, else the default. Group labels count, then the labels common to
/// every alert. A label only some alerts carry cannot route, or a group
/// would change rooms as alerts came and went.
pub fn room_for<'a>(routes: &'a [Route], default: &'a str, n: &Notification) -> &'a str {
    let label = |k: &String| n.group_labels.get(k).or_else(|| n.common_labels.get(k));
    routes
        .iter()
        .find(|r| r.matchers.iter().all(|(k, v)| label(k) == Some(v)))
        .map_or(default, |r| r.room.as_str())
}

/// What reconcile found by comparing open episodes with the groups
/// Alertmanager says are firing.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Finding {
    /// A firing group with no open episode: its notification never arrived.
    MissingThread {
        receiver: String,
        group_labels: Labels,
    },
    /// An open episode whose group is gone: its resolve never arrived.
    UnseenResolve { episode_id: String },
}

/// `firing` is the receiver and group labels of every group Alertmanager
/// reports with an active alert, for the receivers in `receivers`. Episodes
/// of other receivers are left alone: nothing was asked about them.
pub fn reconcile(
    open: &[Episode],
    receivers: &[String],
    firing: &[(String, Labels)],
) -> Vec<Finding> {
    let mut findings = Vec::new();
    for (receiver, group_labels) in firing {
        let known = open
            .iter()
            .any(|e| &e.receiver == receiver && &e.group_labels == group_labels);
        if !known {
            findings.push(Finding::MissingThread {
                receiver: receiver.clone(),
                group_labels: group_labels.clone(),
            });
        }
    }
    for e in open.iter().filter(|e| receivers.contains(&e.receiver)) {
        let still_firing = firing
            .iter()
            .any(|(r, l)| r == &e.receiver && l == &e.group_labels);
        if !still_firing {
            findings.push(Finding::UnseenResolve {
                episode_id: e.id.clone(),
            });
        }
    }
    findings
}

/// Holds a finding back until it has stood for `grace` seconds, and returns
/// the ones to act on plus the ones still waiting (with when each was first
/// seen). A group inside its `group_wait` has not been notified yet, and a
/// resolve may be on its way: acting at once would open a thread the
/// webhook is about to open, or close one it is about to close.
pub fn confirmed(
    findings: Vec<Finding>,
    pending: &BTreeMap<Finding, i64>,
    now: i64,
    grace: i64,
) -> (Vec<Finding>, BTreeMap<Finding, i64>) {
    let mut act = Vec::new();
    let mut wait = BTreeMap::new();
    for finding in findings {
        let first_seen = pending.get(&finding).copied().unwrap_or(now);
        if now - first_seen >= grace {
            act.push(finding);
        } else {
            wait.insert(finding, first_seen);
        }
    }
    (act, wait)
}

/// Closes an episode whose group has gone without a resolve notification.
pub fn close_unseen(e: &Episode, now: i64) -> (Episode, Vec<Action>) {
    let mut episode = e.clone();
    let firing = std::mem::take(&mut episode.firing);
    episode.resolved.extend(firing);
    episode.last_seen = now;
    episode.closed_at = Some(now);
    (
        episode,
        vec![Action::Reply(Reply::Resolved), Action::EditRoot],
    )
}

// The IRM relay's decisions. They are here, with the rest, so that they can
// be tested without IRM.

/// An IRM alert group's state. IRM's API calls the first one `new` and its
/// screens call it firing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum IrmState {
    Firing,
    Acknowledged,
    Silenced,
    Resolved,
}

impl IrmState {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "new" | "firing" => Some(Self::Firing),
            "acknowledged" => Some(Self::Acknowledged),
            "silenced" => Some(Self::Silenced),
            "resolved" => Some(Self::Resolved),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Firing => "firing",
            Self::Acknowledged => "acknowledged",
            Self::Silenced => "silenced",
            Self::Resolved => "resolved",
        }
    }
}

/// A change of an IRM alert group's state that is worth a line in the thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IrmChange {
    Acknowledged,
    Unacknowledged,
    Silenced,
    Unsilenced,
    Resolved,
    Reopened,
}

impl IrmChange {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Acknowledged => "acknowledged",
            Self::Unacknowledged => "unacknowledged",
            Self::Silenced => "silenced",
            Self::Unsilenced => "unsilenced",
            Self::Resolved => "resolved",
            Self::Reopened => "reopened",
        }
    }
}

/// What to say when a group last relayed as `relayed` is now `current`. A
/// group nothing has been said about counts as firing.
///
/// A resolve is relayed only when a person did it. IRM also resolves a group
/// when Alertmanager's resolve reaches it, and the thread has that already:
/// saying it twice would make every resolved alert look hand-closed.
pub fn irm_change(relayed: IrmState, current: IrmState, by_user: bool) -> Option<IrmChange> {
    use IrmState::*;
    match (relayed, current) {
        (a, b) if a == b => None,
        (_, Acknowledged) => Some(IrmChange::Acknowledged),
        (_, Silenced) => Some(IrmChange::Silenced),
        (_, Resolved) => by_user.then_some(IrmChange::Resolved),
        (Acknowledged, Firing) => Some(IrmChange::Unacknowledged),
        (Silenced, Firing) => Some(IrmChange::Unsilenced),
        (Resolved, Firing) => Some(IrmChange::Reopened),
        (Firing, Firing) => None,
    }
}

/// IRM and this service receive the same notification, but not at the same
/// instant, so an alert group's creation time is matched to an episode's
/// span with this much slack on either side.
pub const IRM_MATCH_SLACK_SECS: i64 = 300;

/// The episode an IRM alert group belongs to, among the episodes that share
/// its `groupKey`: the latest one that had opened by the time the group was
/// created and had not closed before it. Without the time test a new alert
/// group would be matched to the previous episode of the same group while
/// this service is still waiting for the notification.
pub fn irm_episode<'a>(
    episodes: impl IntoIterator<Item = &'a Episode>,
    group_created_at: i64,
) -> Option<&'a Episode> {
    episodes
        .into_iter()
        .filter(|e| e.opened_at <= group_created_at + IRM_MATCH_SLACK_SECS)
        .filter(|e| {
            e.closed_at
                .is_none_or(|closed| group_created_at <= closed + IRM_MATCH_SLACK_SECS)
        })
        .max_by_key(|e| e.opened_at)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncidentChange {
    Declared,
    Resolved,
}

impl IncidentChange {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Declared => "declared",
            Self::Resolved => "resolved",
        }
    }
}

/// `known` is whether the incident was active when last seen, or `None` for
/// one never seen. An incident first seen already resolved is old news and
/// gets no message, and one reopened is not announced a second time.
pub fn incident_change(known: Option<bool>, active: bool) -> Option<IncidentChange> {
    match (known, active) {
        (None, true) => Some(IncidentChange::Declared),
        (Some(true), false) => Some(IncidentChange::Resolved),
        _ => None,
    }
}
