//! The Grafana Cloud IRM relay.
//!
//! IRM's outgoing webhooks reach only public URLs, so this polls. It reads
//! the alert groups of the configured integrations and the incident list,
//! and posts what changed into the thread of the episode each belongs to.
//! It only reads: the two incident calls are POSTs because that API is RPC
//! over POST, and they are queries.
//!
//! An alert group is matched to an episode through the `groupKey` in the
//! Alertmanager payload IRM stored, so the match holds only when IRM and
//! this service are sent the same notifications.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use reqwest::{Client, StatusCode};
use serde_json::{Value, json};

use crate::config::{IrmConfig, Secret};
use crate::episodes::{self, IncidentChange, IrmState};
use crate::render::{self, IncidentView, IrmGroupView};
use crate::store::{IrmGroup, IrmIncident, Stored};
use crate::webhook::{self, App, ProcessError};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);
/// A list longer than this many pages is cut off. It bounds one pass if the
/// API ever kept answering with a next page.
const MAX_PAGES: usize = 20;
/// How long to stay away after a 429 that names no wait.
const DEFAULT_RETRY_AFTER_SECS: u64 = 60;
const INCIDENT_PAGE: u32 = 100;
/// The first pass is retried quietly, for the reason given in `reconcile`.
const STARTUP_RETRIES: u32 = 5;
const STARTUP_RETRY_DELAY: Duration = Duration::from_secs(2);

#[derive(Debug, thiserror::Error)]
pub enum IrmError {
    #[error("request to IRM failed: {0}")]
    Transport(String),
    #[error("IRM answered {0}")]
    Status(u16),
    #[error("IRM asked for a pause of {0} s")]
    RateLimited(u64),
    #[error("IRM's answer was not the expected JSON: {0}")]
    Body(String),
    #[error(transparent)]
    Process(#[from] ProcessError),
}

/// An alert group as the OnCall API lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Group {
    id: String,
    state: IrmState,
    created_at: i64,
    /// Who put it in this state, when IRM names a person.
    by: Option<User>,
    url: String,
}

/// The API names a user by ID; some answers carry the name as well.
#[derive(Debug, Clone, PartialEq, Eq)]
struct User {
    id: Option<String>,
    name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Incident {
    id: String,
    title: String,
    severity: String,
    status: String,
    is_drill: bool,
}

pub struct Irm {
    http: Client,
    oncall: String,
    grafana: String,
    token: Secret,
    /// User ID to name. A failed lookup is remembered too, so a token that
    /// may not read users costs one request per user, not one per pass.
    names: Mutex<HashMap<String, Option<String>>>,
}

impl Irm {
    pub fn new(oncall_url: &str, grafana_url: &str, token: Secret) -> Result<Self, IrmError> {
        let http = Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .user_agent(concat!("matrix-alert-threads/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(transport)?;
        Ok(Self {
            http,
            oncall: oncall_url.trim_end_matches('/').to_string(),
            grafana: grafana_url.trim_end_matches('/').to_string(),
            token,
            names: Mutex::new(HashMap::new()),
        })
    }

    async fn read(&self, request: reqwest::RequestBuilder) -> Result<Value, IrmError> {
        let resp = request
            .bearer_auth(self.token.expose())
            .send()
            .await
            .map_err(transport)?;
        let status = resp.status();
        if status == StatusCode::TOO_MANY_REQUESTS {
            let wait = resp
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(DEFAULT_RETRY_AFTER_SECS);
            return Err(IrmError::RateLimited(wait));
        }
        if !status.is_success() {
            return Err(IrmError::Status(status.as_u16()));
        }
        resp.json()
            .await
            .map_err(|e| IrmError::Body(e.without_url().to_string()))
    }

    async fn oncall_get(&self, url: &str) -> Result<Value, IrmError> {
        self.read(self.http.get(url).header("X-Grafana-URL", &self.grafana))
            .await
    }

    /// Every page of an OnCall list.
    async fn oncall_list(&self, path_and_query: &str) -> Result<Vec<Value>, IrmError> {
        let mut url = format!("{}{path_and_query}", self.oncall);
        let mut all = Vec::new();
        for _ in 0..MAX_PAGES {
            let page = self.oncall_get(&url).await?;
            let results = page
                .get("results")
                .and_then(Value::as_array)
                .ok_or_else(|| IrmError::Body("no results list".into()))?;
            all.extend(results.iter().cloned());
            match page.get("next").and_then(Value::as_str) {
                // The next page is a URL in the answer. It is followed only
                // on the configured API: anywhere else, the request would
                // hand the token to whatever host the answer named.
                Some(next) if next.starts_with(&format!("{}/", self.oncall)) => {
                    url = next.to_string();
                }
                _ => break,
            }
        }
        Ok(all)
    }

    async fn alert_groups(&self, integration: &str, state: &str) -> Result<Vec<Group>, IrmError> {
        let listed = self
            .oncall_list(&format!(
                "/api/v1/alert_groups?integration_id={integration}&state={state}"
            ))
            .await?;
        Ok(listed.iter().filter_map(group_from).collect())
    }

    /// One alert group, or `None` if IRM no longer has it.
    async fn alert_group(&self, id: &str) -> Result<Option<Group>, IrmError> {
        let listed = self
            .oncall_list(&format!("/api/v1/alert_groups?id={id}"))
            .await?;
        Ok(listed
            .iter()
            .filter_map(group_from)
            .find(|group| group.id == id))
    }

    /// The `groupKey` of the Alertmanager notification that made this alert
    /// group, from the payload IRM kept. `None` if the group's alerts carry
    /// none, as for an integration that is not Alertmanager.
    async fn group_key(&self, group_id: &str) -> Result<Option<String>, IrmError> {
        let page = self
            .oncall_get(&format!(
                "{}/api/v1/alerts?alert_group_id={group_id}",
                self.oncall
            ))
            .await?;
        let alerts = page
            .get("results")
            .and_then(Value::as_array)
            .ok_or_else(|| IrmError::Body("no results list".into()))?;
        Ok(alerts
            .iter()
            .filter_map(|a| a.get("payload")?.get("groupKey")?.as_str())
            .find(|key| !key.is_empty())
            .map(str::to_string))
    }

    /// The user's name. Best effort: with no name the message just leaves
    /// out who did it.
    async fn name_of(&self, user: &User) -> Option<String> {
        if let Some(name) = &user.name {
            return Some(name.clone());
        }
        let id = user.id.as_ref().filter(|id| is_id(id))?;
        if let Some(known) = self.names.lock().ok()?.get(id) {
            return known.clone();
        }
        let name = match self
            .oncall_get(&format!("{}/api/v1/users/{id}", self.oncall))
            .await
        {
            Ok(user) => user
                .get("username")
                .and_then(Value::as_str)
                .filter(|n| !n.is_empty())
                .map(str::to_string),
            Err(e) => {
                tracing::debug!(error = %e, "IRM user lookup failed");
                None
            }
        };
        if let Ok(mut names) = self.names.lock() {
            names.insert(id.clone(), name.clone());
        }
        name
    }

    async fn incident_call(&self, method: &str, body: Value) -> Result<Value, IrmError> {
        let url = format!(
            "{}/api/plugins/grafana-irm-app/resources/api/v1/{method}",
            self.grafana
        );
        self.read(self.http.post(url).json(&body)).await
    }

    /// The most recently created incidents, active and resolved.
    async fn incidents(&self) -> Result<Vec<Incident>, IrmError> {
        let answer = self
            .incident_call(
                "IncidentsService.QueryIncidentPreviews",
                json!({"query": {"limit": INCIDENT_PAGE, "orderDirection": "DESC"}}),
            )
            .await?;
        let previews = answer
            .get("incidentPreviews")
            .and_then(Value::as_array)
            .ok_or_else(|| IrmError::Body("no incidentPreviews list".into()))?;
        Ok(previews.iter().filter_map(incident_from).collect())
    }

    /// The alert groups attached to an incident: the one it was declared
    /// from, if it was declared from one.
    async fn incident_alert_groups(&self, incident_id: &str) -> Result<Vec<String>, IrmError> {
        let answer = self
            .incident_call(
                "ActivityService.QueryActivity",
                json!({"query": {
                    "incidentID": incident_id,
                    "limit": 50,
                    "orderDirection": "ASC",
                    "activityKind": ["contextAttached"],
                }}),
            )
            .await?;
        let mut ids = Vec::new();
        alert_group_ids(&answer, &mut ids);
        Ok(ids)
    }

    fn incident_url(&self, id: &str) -> String {
        format!("{}/a/grafana-irm-app/incidents/{id}", self.grafana)
    }
}

fn transport(e: reqwest::Error) -> IrmError {
    // Without the URL: nothing secret is in it, but the message is shorter.
    IrmError::Transport(e.without_url().to_string())
}

/// IRM's IDs are letters and digits. Anything else is not put into a URL.
fn is_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= 64 && s.chars().all(|c| c.is_ascii_alphanumeric())
}

fn user_from(v: &Value) -> Option<User> {
    match v {
        Value::String(id) if !id.is_empty() => Some(User {
            id: Some(id.clone()),
            name: None,
        }),
        Value::Object(o) => {
            let text = |key: &str| o.get(key).and_then(Value::as_str).map(str::to_string);
            let user = User {
                id: text("id").or_else(|| text("pk")),
                name: text("username"),
            };
            (user.id.is_some() || user.name.is_some()).then_some(user)
        }
        _ => None,
    }
}

fn group_from(v: &Value) -> Option<Group> {
    let id = v.get("id")?.as_str().filter(|id| is_id(id))?;
    let state = IrmState::parse(v.get("state")?.as_str()?)?;
    let by = match state {
        IrmState::Acknowledged => v.get("acknowledged_by").and_then(user_from),
        IrmState::Resolved => v.get("resolved_by").and_then(user_from),
        IrmState::Firing | IrmState::Silenced => None,
    };
    Some(Group {
        id: id.to_string(),
        state,
        created_at: parse_rfc3339(v.get("created_at")?.as_str()?)?,
        by,
        url: v
            .pointer("/permalinks/web")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
    })
}

fn incident_from(v: &Value) -> Option<Incident> {
    let text = |key: &str| {
        v.get(key)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    let id = text("incidentID");
    is_id(&id).then(|| Incident {
        id,
        title: text("title"),
        severity: match text("severityLabel") {
            label if label.is_empty() => text("severity"),
            label => label,
        },
        status: text("status"),
        is_drill: v.get("isDrill").and_then(Value::as_bool).unwrap_or(false),
    })
}

/// Collects alert group IDs from anywhere in an activity answer: a field
/// named for one, or a link to one. The link from an incident to its alert
/// group has no documented place, so this looks at every string instead of
/// trusting one path.
fn alert_group_ids(v: &Value, found: &mut Vec<String>) {
    fn add(found: &mut Vec<String>, id: &str) {
        if is_id(id) && !found.iter().any(|f| f == id) {
            found.push(id.to_string());
        }
    }
    match v {
        Value::String(s) => {
            for (at, marker) in s.match_indices("/alert-groups/") {
                let rest = &s[at + marker.len()..];
                let end = rest
                    .find(|c: char| !c.is_ascii_alphanumeric())
                    .unwrap_or(rest.len());
                add(found, &rest[..end]);
            }
        }
        Value::Array(items) => items.iter().for_each(|i| alert_group_ids(i, found)),
        Value::Object(o) => {
            for (key, value) in o {
                let named = key.eq_ignore_ascii_case("alertGroupID")
                    || key.eq_ignore_ascii_case("alert_group_id");
                match value.as_str() {
                    Some(id) if named => add(found, id),
                    _ => alert_group_ids(value, found),
                }
            }
        }
        _ => {}
    }
}

/// Unix seconds from an RFC 3339 time. Fractions of a second are dropped.
fn parse_rfc3339(s: &str) -> Option<i64> {
    let number = |range: std::ops::Range<usize>| s.get(range)?.parse::<i64>().ok();
    let b = s.as_bytes();
    let shaped = b.len() >= 20
        && b[4] == b'-'
        && b[7] == b'-'
        && (b[10] == b'T' || b[10] == b't' || b[10] == b' ')
        && b[13] == b':'
        && b[16] == b':';
    if !shaped {
        return None;
    }
    let (y, mo, d) = (number(0..4)?, number(5..7)?, number(8..10)?);
    let (h, mi, sec) = (number(11..13)?, number(14..16)?, number(17..19)?);
    if !(1..=12).contains(&mo) || !(1..=31).contains(&d) || h > 23 || mi > 59 || sec > 60 {
        return None;
    }
    let zone = s[19..].trim_start_matches(|c: char| c == '.' || c.is_ascii_digit());
    let offset = match zone {
        "Z" | "z" => 0,
        z if z.len() == 6 && (z.starts_with('+') || z.starts_with('-')) && &z[3..4] == ":" => {
            let secs = z[1..3].parse::<i64>().ok()? * 3600 + z[4..6].parse::<i64>().ok()? * 60;
            if z.starts_with('-') { -secs } else { secs }
        }
        _ => return None,
    };
    // Days since 1970-01-01 in the proleptic Gregorian calendar.
    let y = if mo <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let year_of_era = y.rem_euclid(400);
    let day_of_year = (153 * ((mo + 9) % 12) + 2) / 5 + d - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let days = era * 146_097 + day_of_era - 719_468;
    Some(days * 86_400 + h * 3600 + mi * 60 + sec - offset)
}

/// One pass over IRM. Returns how many messages it caused.
pub async fn pass(app: &App, irm: &Irm, config: &IrmConfig, now: i64) -> Result<usize, IrmError> {
    let mut relayed = relay_groups(app, irm, config, now).await?;
    if config.incidents {
        relayed += relay_incidents(app, irm, config, now).await?;
    }
    Ok(relayed)
}

async fn relay_groups(
    app: &App,
    irm: &Irm,
    config: &IrmConfig,
    now: i64,
) -> Result<usize, IrmError> {
    // Resolved groups are not listed: there is no end to them. A group this
    // service was following that has left the lists is asked about by ID.
    let mut current = BTreeMap::new();
    for integration in &config.integrations {
        for state in ["new", "acknowledged", "silenced"] {
            for group in irm.alert_groups(integration, state).await? {
                current.insert(group.id.clone(), group);
            }
        }
    }
    let followed = app
        .store
        .irm_groups_unresolved()
        .await
        .map_err(ProcessError::from)?;
    for mut row in followed {
        if current.contains_key(&row.id) {
            continue;
        }
        match irm.alert_group(&row.id).await? {
            Some(group) => {
                current.insert(group.id.clone(), group);
            }
            None => {
                // Deleted in IRM. Stop asking.
                row.state = IrmState::Resolved;
                row.seen_at = now;
                app.store
                    .save_irm_group(&row)
                    .await
                    .map_err(ProcessError::from)?;
            }
        }
    }

    let mut relayed = 0;
    for group in current.values() {
        if relay_group(app, irm, group, now).await? {
            relayed += 1;
        }
    }
    Ok(relayed)
}

async fn relay_group(app: &App, irm: &Irm, group: &Group, now: i64) -> Result<bool, IrmError> {
    let known = app
        .store
        .irm_group(&group.id)
        .await
        .map_err(ProcessError::from)?;
    let mut row = match known {
        Some(row) => row,
        None => IrmGroup {
            id: group.id.clone(),
            // Asked once per group. A group without one is remembered with
            // an empty key and never matched.
            group_key: irm.group_key(&group.id).await?.unwrap_or_default(),
            created_at: group.created_at,
            episode_id: None,
            state: IrmState::Firing,
            changes: 0,
            seen_at: now,
        },
    };
    row.seen_at = now;
    // Looked up before the lock is taken, so a slow answer from IRM does not
    // hold up a notification.
    let by = match &group.by {
        Some(user) if group.state != row.state => irm.name_of(user).await,
        _ => None,
    };

    let _one_at_a_time = app.serial.lock().await;
    if row.episode_id.is_none() && !row.group_key.is_empty() {
        let candidates = app
            .store
            .episodes_for(&row.group_key)
            .await
            .map_err(ProcessError::from)?;
        row.episode_id =
            episodes::irm_episode(candidates.iter().map(|s| &s.episode), row.created_at)
                .map(|e| e.id.clone());
    }
    let stored = match &row.episode_id {
        Some(id) => app.store.episode(id).await.map_err(ProcessError::from)?,
        None => None,
    };
    let Some(stored) = stored else {
        // No thread yet, or none ever (another route's group, or an episode
        // already pruned). The relayed state is left as it was, so that a
        // thread that appears later is told what it missed. A resolved
        // group is finished either way.
        if group.state == IrmState::Resolved {
            row.state = IrmState::Resolved;
        }
        app.store
            .save_irm_group(&row)
            .await
            .map_err(ProcessError::from)?;
        return Ok(false);
    };

    let change = episodes::irm_change(row.state, group.state, group.by.is_some());
    if let Some(change) = change {
        let view = IrmGroupView {
            id: &group.id,
            state: group.state,
            url: &group.url,
            by: by.as_deref(),
        };
        let content = render::irm_reply(
            &stored.episode,
            &view,
            change,
            row.changes + 1,
            &stored.root_event_id,
            app.messages.irm,
        );
        let txn = webhook::txn_id(&stored.episode.id, "irm", Some(&content));
        webhook::send_once(app, &stored.room, &stored.episode.id, &txn, &content, now).await?;
        row.changes += 1;
        app.metrics
            .irm_relayed
            .with_label_values(&[change.as_str()])
            .inc();
        tracing::info!(
            episode = %stored.episode.id,
            alert_group = %group.id,
            change = change.as_str(),
            "IRM state relayed"
        );
    }
    // Saved after the send: if the send fails, the next pass decides the
    // same change again and `send_once` keeps it from going out twice.
    row.state = group.state;
    app.store
        .save_irm_group(&row)
        .await
        .map_err(ProcessError::from)?;
    Ok(change.is_some())
}

async fn relay_incidents(
    app: &App,
    irm: &Irm,
    config: &IrmConfig,
    now: i64,
) -> Result<usize, IrmError> {
    let mut relayed = 0;
    for incident in irm.incidents().await? {
        if incident.is_drill && !config.include_drills {
            continue;
        }
        let known = app
            .store
            .irm_incident(&incident.id)
            .await
            .map_err(ProcessError::from)?;
        let active = incident.status == "active";
        match episodes::incident_change(known.as_ref().map(|k| k.active), active) {
            Some(IncidentChange::Declared) => {
                declare(app, irm, &incident, now).await?;
                relayed += 1;
            }
            Some(IncidentChange::Resolved) => {
                if let Some(known) = known {
                    resolve(app, irm, &incident, known, now).await?;
                    relayed += 1;
                }
            }
            None if known.is_none() => {
                // First seen already resolved. Remembered, so it is not
                // looked at again, and it gets no message.
                let row = IrmIncident {
                    id: incident.id.clone(),
                    active,
                    room: String::new(),
                    thread_event_id: String::new(),
                    episode_id: None,
                    seen_at: now,
                };
                app.store
                    .save_irm_incident(&row)
                    .await
                    .map_err(ProcessError::from)?;
            }
            None => {}
        }
    }
    Ok(relayed)
}

/// The send-record key for an incident's messages: the episode they are
/// about, or the incident itself when it belongs to none.
fn incident_key(episode_id: Option<&str>, incident_id: &str) -> String {
    episode_id.map_or_else(|| format!("incident-{incident_id}"), str::to_string)
}

async fn declare(app: &App, irm: &Irm, incident: &Incident, now: i64) -> Result<(), IrmError> {
    let group_ids = irm.incident_alert_groups(&incident.id).await?;

    let _one_at_a_time = app.serial.lock().await;
    // The thread of the alert group the incident was declared from, if this
    // service has one. An incident declared by hand has no alert group and
    // goes to the default room on its own.
    let mut home: Option<(Stored, String)> = None;
    for group_id in &group_ids {
        let row = app
            .store
            .irm_group(group_id)
            .await
            .map_err(ProcessError::from)?;
        let Some(episode_id) = row.and_then(|r| r.episode_id) else {
            continue;
        };
        if let Some(stored) = app
            .store
            .episode(&episode_id)
            .await
            .map_err(ProcessError::from)?
        {
            home = Some((stored, group_id.clone()));
            break;
        }
    }
    let url = irm.incident_url(&incident.id);
    let (room, thread, episode_id, alert_group_id) = match &home {
        Some((stored, group_id)) => (
            stored.room.clone(),
            Some(stored.root_event_id.clone()),
            Some(stored.episode.id.clone()),
            Some(group_id.as_str()),
        ),
        None => (
            app.room.clone(),
            None,
            None,
            group_ids.first().map(String::as_str),
        ),
    };
    let view = IncidentView {
        id: &incident.id,
        title: &incident.title,
        severity: &incident.severity,
        status: &incident.status,
        is_drill: incident.is_drill,
        url: &url,
        alert_group_id,
    };
    let content = render::incident(
        &view,
        IncidentChange::Declared,
        episode_id.as_deref(),
        thread.as_deref(),
        app.messages.incident,
    );
    let key = incident_key(episode_id.as_deref(), &incident.id);
    let txn = webhook::txn_id(&key, "incident", Some(&content));
    let event_id = webhook::send_once(app, &room, &key, &txn, &content, now).await?;
    app.metrics
        .irm_relayed
        .with_label_values(&["incident_declared"])
        .inc();
    tracing::info!(incident = %incident.id, episode = ?episode_id, "IRM incident relayed");
    let row = IrmIncident {
        id: incident.id.clone(),
        active: true,
        room,
        // Later messages about the incident go under the episode's root, or
        // under this declaration when there is no episode.
        thread_event_id: thread.unwrap_or(event_id),
        episode_id,
        seen_at: now,
    };
    app.store
        .save_irm_incident(&row)
        .await
        .map_err(ProcessError::from)?;
    Ok(())
}

async fn resolve(
    app: &App,
    irm: &Irm,
    incident: &Incident,
    mut known: IrmIncident,
    now: i64,
) -> Result<(), IrmError> {
    let _one_at_a_time = app.serial.lock().await;
    let url = irm.incident_url(&incident.id);
    let view = IncidentView {
        id: &incident.id,
        title: &incident.title,
        severity: &incident.severity,
        status: &incident.status,
        is_drill: incident.is_drill,
        url: &url,
        alert_group_id: None,
    };
    let content = render::incident(
        &view,
        IncidentChange::Resolved,
        known.episode_id.as_deref(),
        Some(&known.thread_event_id),
        app.messages.incident,
    );
    let key = incident_key(known.episode_id.as_deref(), &incident.id);
    let txn = webhook::txn_id(&key, "incident", Some(&content));
    webhook::send_once(app, &known.room, &key, &txn, &content, now).await?;
    app.metrics
        .irm_relayed
        .with_label_values(&["incident_resolved"])
        .inc();
    tracing::info!(incident = %incident.id, "IRM incident resolve relayed");
    known.active = false;
    known.seen_at = now;
    app.store
        .save_irm_incident(&known)
        .await
        .map_err(ProcessError::from)?;
    Ok(())
}

/// Polls until the process ends. A failed pass changes nothing and the next
/// one starts from the same stored state.
pub async fn run(app: Arc<App>, irm: Irm, config: IrmConfig) {
    let mut early_retries = STARTUP_RETRIES;
    loop {
        let mut wait = config.interval_secs;
        match pass(&app, &irm, &config, webhook::unix_now()).await {
            Ok(_) => early_retries = 0,
            Err(IrmError::RateLimited(secs)) => {
                early_retries = 0;
                app.metrics.irm_errors.inc();
                tracing::warn!(secs, "IRM rate limit reached; pausing");
                wait = wait.max(secs);
            }
            Err(e) if early_retries > 0 => {
                early_retries -= 1;
                tracing::debug!(error = %e, "first IRM pass failed; retrying");
                tokio::time::sleep(STARTUP_RETRY_DELAY).await;
                continue;
            }
            Err(e) => {
                app.metrics.irm_errors.inc();
                tracing::warn!(error = %e, "IRM pass failed");
            }
        }
        tokio::time::sleep(Duration::from_secs(wait)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc3339_times_parse() {
        assert_eq!(parse_rfc3339("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(parse_rfc3339("2026-01-01T10:00:00Z"), Some(1_767_261_600));
        assert_eq!(
            parse_rfc3339("2026-01-01T10:00:00.267562Z"),
            Some(1_767_261_600)
        );
        assert_eq!(
            parse_rfc3339("2026-01-01T12:00:00+02:00"),
            Some(1_767_261_600)
        );
        assert_eq!(
            parse_rfc3339("2026-01-01T05:30:00.5-04:30"),
            Some(1_767_261_600)
        );
        assert_eq!(parse_rfc3339("2024-02-29T00:00:00Z"), Some(1_709_164_800));
        for bad in [
            "",
            "2026-01-01",
            "2026-13-01T00:00:00Z",
            "2026-01-01T10:00:00",
            "nonsense-of-length-20",
        ] {
            assert_eq!(parse_rfc3339(bad), None, "{bad}");
        }
    }

    #[test]
    fn groups_are_read_leniently() {
        let g = group_from(&json!({
            "id": "I1ABC",
            "state": "acknowledged",
            "created_at": "2026-01-01T10:00:00.1Z",
            "acknowledged_by": "U1",
            "resolved_by": null,
            "permalinks": {"web": "https://example.grafana.net/a/grafana-irm-app/alert-groups/I1ABC"},
        }))
        .unwrap();
        assert_eq!(g.state, IrmState::Acknowledged);
        assert_eq!(g.by.unwrap().id.as_deref(), Some("U1"));

        let g = group_from(&json!({
            "id": "I2", "state": "resolved", "created_at": "2026-01-01T10:00:00Z",
            "resolved_by": {"pk": "U2", "username": "alice"},
        }))
        .unwrap();
        assert_eq!(g.by.unwrap().name.as_deref(), Some("alice"));
        assert_eq!(g.url, "");

        // Resolved by Alertmanager's resolve: nobody is named.
        let g = group_from(
            &json!({"id": "I3", "state": "resolved", "created_at": "2026-01-01T10:00:00Z"}),
        )
        .unwrap();
        assert_eq!(g.by, None);

        assert_eq!(group_from(&json!({"id": "I4", "state": "new"})), None);
        assert_eq!(
            group_from(
                &json!({"id": "../users", "state": "new", "created_at": "2026-01-01T10:00:00Z"})
            ),
            None
        );
    }

    #[test]
    fn alert_group_ids_are_found_wherever_they_are() {
        let answer = json!({"activityItems": [
            {"activityKind": "contextAttached", "url": "https://example.grafana.net/a/grafana-irm-app/alert-groups/I1ABC?tab=x"},
            {"fieldValues": {"context": {"alertGroupID": "I2DEF"}}},
            {"body": "see /alert-groups/I1ABC and /alert-groups/../etc"},
            {"alert_group_id": 7},
        ]});
        let mut ids = Vec::new();
        alert_group_ids(&answer, &mut ids);
        assert_eq!(ids, ["I1ABC", "I2DEF"]);
    }

    #[test]
    fn incidents_are_read_leniently() {
        let i = incident_from(&json!({
            "incidentID": "42", "title": "Shop is down", "status": "active",
            "severityLabel": "critical", "isDrill": true,
        }))
        .unwrap();
        assert_eq!((i.id.as_str(), i.is_drill), ("42", true));
        assert_eq!(i.severity, "critical");
        assert_eq!(incident_from(&json!({"title": "no id"})), None);
        assert_eq!(incident_from(&json!({"incidentID": "4/2"})), None);
    }
}
