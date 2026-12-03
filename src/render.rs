//! Turns an episode and a notification into Matrix message content.
//!
//! Pure, like `episodes`. Everything that came from an alert is untrusted:
//! it is escaped before it enters `formatted_body`, URLs are linked only when
//! they are http(s), and `m.mentions` is always set so that text inside an
//! alert cannot ping anyone.

use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::episodes::{
    Alert, Episode, IncidentChange, IrmChange, IrmState, Notification, Origin, Reply, Status,
};

/// Prefix of the structured content fields (`<prefix>.alert`). Consumers
/// match on it: do not change the value without being asked.
pub const FIELD_PREFIX: &str = "io.github.greennosedmule.matrix-alert-threads";

/// Version of the structured field's layout.
pub const FIELD_VERSION: u32 = 1;

/// A Matrix event may be 65,536 bytes including what the server adds
/// (signatures, hashes, auth and previous events). Content is kept well under
/// that, or the homeserver rejects the event and the alert is never shown.
const MAX_CONTENT_BYTES: usize = 48_000;
/// Alerts listed in the text of one message.
const MAX_LISTED: usize = 10;
const MAX_LABEL_TEXT: usize = 200;
const MAX_SUMMARY_TEXT: usize = 300;
/// Annotation values in the structured field are cut to this many characters,
/// so one enormous description cannot push every alert out of the event.
const MAX_ANNOTATION_CHARS: usize = 2048;

/// `m.text` notifies phones under default push rules and `m.notice` does not,
/// so the message type is the volume control for each kind of update.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum MsgType {
    #[serde(rename = "m.text")]
    Text,
    #[serde(rename = "m.notice")]
    Notice,
}

impl MsgType {
    fn as_str(self) -> &'static str {
        match self {
            MsgType::Text => "m.text",
            MsgType::Notice => "m.notice",
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MessageTypes {
    pub root: MsgType,
    pub joined: MsgType,
    pub partly_resolved: MsgType,
    pub resolved: MsgType,
    /// An IRM alert group acknowledged, silenced or resolved by a person.
    pub irm: MsgType,
    /// An IRM incident declared or resolved.
    pub incident: MsgType,
}

impl Default for MessageTypes {
    fn default() -> Self {
        Self {
            root: MsgType::Text,
            joined: MsgType::Text,
            partly_resolved: MsgType::Text,
            resolved: MsgType::Text,
            // Whoever acknowledged an alert knows they did; the rest of the
            // room can read it without their phones buzzing.
            irm: MsgType::Notice,
            incident: MsgType::Text,
        }
    }
}

impl MessageTypes {
    pub fn for_reply(&self, reply: &Reply) -> MsgType {
        match reply {
            Reply::Joined(_) => self.joined,
            Reply::PartlyResolved(_) => self.partly_resolved,
            Reply::Resolved => self.resolved,
        }
    }
}

/// The thread root, posted when an episode opens.
pub fn root(ep: &Episode, n: &Notification, msgtype: MsgType) -> Value {
    let (plain, html) = root_text(ep, n, None);
    fitted(n, |keep| {
        Value::Object(message(
            msgtype,
            &plain,
            &html,
            field(ep, n, "opened", &[], keep),
        ))
    })
}

/// A message in the episode's thread.
///
/// The content depends only on the notification and the stored episode, never
/// on the clock: a retry must render the same bytes to be recognised as
/// already sent.
pub fn reply(
    ep: &Episode,
    n: &Notification,
    reply: &Reply,
    root_event_id: &str,
    msgtype: MsgType,
) -> Value {
    let (plain, html) = reply_text(ep, n, reply);
    let (event, changed): (&str, &[String]) = match reply {
        Reply::Joined(fps) => ("joined", fps),
        Reply::PartlyResolved(fps) => ("partly_resolved", fps),
        Reply::Resolved => ("resolved", &[]),
    };
    fitted(n, |keep| {
        let mut content = message(msgtype, &plain, &html, field(ep, n, event, changed, keep));
        // The fallback names the root, not the latest reply as the
        // specification suggests: a client without threads then quotes the
        // alert each update belongs to (see docs/reference.md).
        content.insert(
            "m.relates_to".into(),
            json!({
                "rel_type": "m.thread",
                "event_id": root_event_id,
                "is_falling_back": true,
                "m.in_reply_to": {"event_id": root_event_id},
            }),
        );
        Value::Object(content)
    })
}

/// An edit of the root showing the episode's current state. `now` is the time
/// of the notification that caused it.
pub fn edit(
    ep: &Episode,
    n: &Notification,
    root_event_id: &str,
    msgtype: MsgType,
    now: i64,
) -> Value {
    let (plain, html) = root_text(ep, n, Some(now));
    fitted(n, |keep| {
        let new_content = message(msgtype, &plain, &html, field(ep, n, "updated", &[], keep));
        // The outer body is only what clients without edit support show; the
        // structured field is not repeated there, to leave room for alerts.
        json!({
            "msgtype": msgtype.as_str(),
            "body": format!("* {plain}"),
            "format": "org.matrix.custom.html",
            "formatted_body": format!("* {html}"),
            "m.mentions": {},
            "m.new_content": new_content,
            "m.relates_to": {"rel_type": "m.replace", "event_id": root_event_id},
        })
    })
}

fn message(msgtype: MsgType, plain: &str, html: &str, field: Value) -> Map<String, Value> {
    named_message(msgtype, plain, html, "alert", field)
}

fn named_message(
    msgtype: MsgType,
    plain: &str,
    html: &str,
    field_name: &str,
    field: Value,
) -> Map<String, Value> {
    let mut m = Map::new();
    m.insert("msgtype".into(), msgtype.as_str().into());
    m.insert("body".into(), plain.into());
    m.insert("format".into(), "org.matrix.custom.html".into());
    m.insert("formatted_body".into(), html.into());
    // Empty on purpose: it states that nobody is mentioned, whatever the
    // alert text says.
    m.insert("m.mentions".into(), json!({}));
    m.insert(format!("{FIELD_PREFIX}.{field_name}"), field);
    m
}

fn in_thread(content: &mut Map<String, Value>, root_event_id: &str) {
    content.insert(
        "m.relates_to".into(),
        json!({
            "rel_type": "m.thread",
            "event_id": root_event_id,
            "is_falling_back": true,
            "m.in_reply_to": {"event_id": root_event_id},
        }),
    );
}

/// A line of text followed by a link, when the URL is one that may be linked.
fn with_link(text: &str, label: &str, url: &str) -> Line {
    let mut line = Line::text(text);
    if let Some(url) = safe_url(url) {
        line.plain.push_str(&format!(" ({label}: {url})"));
        line.html
            .push_str(&format!(" (<a href=\"{}\">{label}</a>)", escape(url)));
    }
    line
}

/// An IRM alert group as the relay read it. Its text comes from IRM and is
/// as untrusted as an alert's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IrmGroupView<'a> {
    pub id: &'a str,
    pub state: IrmState,
    pub url: &'a str,
    /// The person who made the change, when IRM names one.
    pub by: Option<&'a str>,
}

/// A thread reply saying what happened to the episode's IRM alert group.
/// `seq` counts the changes relayed for this group, so that two messages
/// with the same words are still two messages.
pub fn irm_reply(
    ep: &Episode,
    group: &IrmGroupView<'_>,
    change: IrmChange,
    seq: i64,
    root_event_id: &str,
    msgtype: MsgType,
) -> Value {
    let what = match change {
        IrmChange::Acknowledged => "Acknowledged in IRM",
        IrmChange::Unacknowledged => "No longer acknowledged in IRM",
        IrmChange::Silenced => "Silenced in IRM",
        IrmChange::Unsilenced => "No longer silenced in IRM",
        IrmChange::Resolved => "Resolved in IRM",
        IrmChange::Reopened => "Reopened in IRM",
    };
    let by = group.by.map(|name| first_line(name, MAX_LABEL_TEXT));
    let text = match &by {
        Some(name) => format!("{what} by {name}"),
        None => what.to_string(),
    };
    let line = with_link(&text, "alert group", group.url);
    let field = json!({
        "version": FIELD_VERSION,
        "event": change.as_str(),
        "seq": seq,
        "episode_id": ep.id,
        "group_key": ep.group_key,
        "alert_group_id": group.id,
        "state": group.state,
        "by": by,
        "url": safe_url(group.url),
    });
    let mut content = named_message(msgtype, &line.plain, &line.html, "irm", field);
    in_thread(&mut content, root_event_id);
    Value::Object(content)
}

/// An IRM incident as the relay read it. Untrusted, like alert text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncidentView<'a> {
    pub id: &'a str,
    pub title: &'a str,
    pub severity: &'a str,
    pub status: &'a str,
    pub is_drill: bool,
    pub url: &'a str,
    /// The alert group it was declared from, if any.
    pub alert_group_id: Option<&'a str>,
}

/// "Incident declared" or "Incident resolved". With `thread` it is a reply
/// there (an episode's thread, or under the declaration); without, it is a
/// message of its own in the room.
pub fn incident(
    inc: &IncidentView<'_>,
    change: IncidentChange,
    episode_id: Option<&str>,
    thread: Option<&str>,
    msgtype: MsgType,
) -> Value {
    let what = match (change, inc.is_drill) {
        (IncidentChange::Declared, false) => "Incident declared",
        (IncidentChange::Declared, true) => "Drill incident declared",
        (IncidentChange::Resolved, false) => "Incident resolved",
        (IncidentChange::Resolved, true) => "Drill incident resolved",
    };
    let title = first_line(inc.title, MAX_SUMMARY_TEXT);
    let severity = first_line(inc.severity, MAX_LABEL_TEXT);
    let mut text = format!("{what}: {title}");
    if !severity.is_empty() {
        text.push_str(&format!(" [{severity}]"));
    }
    let line = with_link(&text, "incident", inc.url);
    let field = json!({
        "version": FIELD_VERSION,
        "event": change.as_str(),
        "incident_id": inc.id,
        "title": clip(inc.title, MAX_ANNOTATION_CHARS),
        "severity": severity,
        "status": first_line(inc.status, MAX_LABEL_TEXT),
        "is_drill": inc.is_drill,
        "url": safe_url(inc.url),
        "episode_id": episode_id,
        "alert_group_id": inc.alert_group_id,
    });
    let mut content = named_message(msgtype, &line.plain, &line.html, "incident", field);
    if let Some(root) = thread {
        in_thread(&mut content, root);
    }
    Value::Object(content)
}

/// Builds the content with as many alerts in the structured field as fit.
fn fitted(n: &Notification, build: impl Fn(usize) -> Value) -> Value {
    let fits = |v: &Value| v.to_string().len() <= MAX_CONTENT_BYTES;
    let all = build(n.alerts.len());
    if fits(&all) {
        return all;
    }
    // Size grows with the number of alerts kept, so search for the largest
    // number that fits. Zero is sent even if it is still too big: there is
    // nothing more to drop.
    let (mut lo, mut hi) = (0, n.alerts.len());
    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        if fits(&build(mid)) {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    build(lo)
}

/// The structured field other bots read instead of parsing text.
fn field(ep: &Episode, n: &Notification, event: &str, changed: &[String], keep: usize) -> Value {
    // Alerts this message is about come first, then firing ones, so that a
    // cut drops the least interesting.
    let mut alerts: Vec<&Alert> = n.alerts.iter().collect();
    alerts.sort_by_key(|a| {
        (
            !changed.contains(&a.fingerprint),
            a.status == Status::Resolved,
        )
    });
    let kept: Vec<Value> = alerts
        .iter()
        .take(keep)
        .map(|a| {
            let annotations: Map<String, Value> = a
                .annotations
                .iter()
                .map(|(k, v)| (k.clone(), clip(v, MAX_ANNOTATION_CHARS).into()))
                .collect();
            json!({
                "fingerprint": a.fingerprint,
                "status": a.status,
                "labels": a.labels,
                "annotations": annotations,
                "starts_at": a.starts_at,
                "ends_at": a.ends_at,
                "generator_url": a.generator_url,
            })
        })
        .collect();
    let common_annotations: Map<String, Value> = n
        .common_annotations
        .iter()
        .map(|(k, v)| (k.clone(), clip(v, MAX_ANNOTATION_CHARS).into()))
        .collect();
    json!({
        "version": FIELD_VERSION,
        "event": event,
        "origin": n.origin,
        "episode_id": ep.id,
        "group_key": ep.group_key,
        "receiver": ep.receiver,
        "status": if ep.is_open() { Status::Firing } else { Status::Resolved },
        "opened_at": rfc3339(ep.opened_at),
        "closed_at": ep.closed_at.map(rfc3339),
        "firing": ep.firing.len(),
        "resolved": ep.resolved.len(),
        "group_labels": n.group_labels,
        "common_labels": n.common_labels,
        "common_annotations": common_annotations,
        "external_url": n.external_url,
        "notification_reason": n.notification_reason,
        "changed": changed,
        "alerts": kept,
        // Cut by Alertmanager's max_alerts, and cut here to fit the event.
        "truncated_alerts": n.truncated_alerts,
        "omitted_alerts": n.alerts.len() - kept.len(),
    })
}

/// One line of a message, as plain text and as HTML.
struct Line {
    plain: String,
    html: String,
}

impl Line {
    fn text(s: impl AsRef<str>) -> Self {
        Self {
            plain: s.as_ref().to_string(),
            html: escape(s.as_ref()),
        }
    }
}

fn assemble(lines: Vec<Line>, items: Vec<Line>, footers: Vec<Line>) -> (String, String) {
    let join = |ls: &[Line], html: bool, sep: &str| {
        ls.iter()
            .map(|l| {
                if html {
                    l.html.as_str()
                } else {
                    l.plain.as_str()
                }
            })
            .collect::<Vec<_>>()
            .join(sep)
    };
    let mut plain = join(&lines, false, "\n");
    let mut html = join(&lines, true, "<br>");
    if !items.is_empty() {
        for item in &items {
            plain.push_str("\n• ");
            plain.push_str(&item.plain);
        }
        html.push_str("<ul><li>");
        html.push_str(&join(&items, true, "</li><li>"));
        html.push_str("</li></ul>");
    }
    if !footers.is_empty() {
        plain.push('\n');
        plain.push_str(&join(&footers, false, "\n"));
        if items.is_empty() {
            html.push_str("<br>");
        }
        html.push_str(&join(&footers, true, "<br>"));
    }
    (plain, html)
}

/// "HighLatency (shop)": the alert name, then the other group label values.
fn title(n: &Notification) -> String {
    let name = n
        .common_labels
        .get("alertname")
        .or_else(|| n.group_labels.get("alertname"))
        .map(|s| clip(s, MAX_LABEL_TEXT))
        .unwrap_or_else(|| "alerts".into());
    let rest: Vec<String> = n
        .group_labels
        .iter()
        .filter(|(k, _)| k.as_str() != "alertname")
        .map(|(_, v)| clip(v, MAX_LABEL_TEXT))
        .collect();
    if rest.is_empty() {
        name
    } else {
        format!("{name} ({})", rest.join(", "))
    }
}

fn first_line(s: &str, max: usize) -> String {
    clip(s.lines().next().unwrap_or("").trim(), max)
}

fn summary_of(annotations: &crate::episodes::Labels) -> Option<String> {
    ["summary", "description", "message"]
        .iter()
        .filter_map(|k| annotations.get(*k))
        .map(|s| first_line(s, MAX_SUMMARY_TEXT))
        .find(|s| !s.is_empty())
}

fn headline(ep: &Episode, n: &Notification, with_summary: bool) -> Line {
    let (tag, mut rest) = match ep.closed_at {
        None => ("🔴 FIRING", format!(" {}", title(n))),
        Some(closed) => (
            "🟢 RESOLVED",
            format!(" {} after {}", title(n), duration(closed - ep.opened_at)),
        ),
    };
    if with_summary && let Some(s) = summary_of(&n.common_annotations) {
        rest.push_str(": ");
        rest.push_str(&s);
    }
    Line {
        plain: format!("{tag}{rest}"),
        html: format!("<strong>{tag}</strong>{}", escape(&rest)),
    }
}

/// What tells this alert from the others in its group: the labels that are
/// not common to all, and its own summary when the group has no common one.
fn alert_line(n: &Notification, a: &Alert, mark_resolved: bool) -> Line {
    let own: Vec<String> = a
        .labels
        .iter()
        .filter(|(k, v)| n.common_labels.get(*k) != Some(*v))
        .map(|(k, v)| format!("{}={}", clip(k, MAX_LABEL_TEXT), clip(v, MAX_LABEL_TEXT)))
        .collect();
    let mut text = if own.is_empty() {
        a.fingerprint.clone()
    } else {
        own.join(", ")
    };
    if summary_of(&n.common_annotations).is_none()
        && let Some(s) = summary_of(&a.annotations)
    {
        text.push_str(": ");
        text.push_str(&s);
    }
    if mark_resolved && a.status == Status::Resolved {
        text.push_str(" (resolved)");
    }
    let mut line = Line::text(&text);
    if let Some(url) = safe_url(&a.generator_url) {
        line.html
            .push_str(&format!(" <a href=\"{}\">source</a>", escape(url)));
    }
    line
}

fn listed(n: &Notification, alerts: Vec<&Alert>, extra: usize, mark_resolved: bool) -> Vec<Line> {
    let mut items: Vec<Line> = alerts
        .iter()
        .take(MAX_LISTED)
        .map(|a| alert_line(n, a, mark_resolved))
        .collect();
    let more = alerts.len().saturating_sub(MAX_LISTED) + extra;
    if more > 0 {
        items.push(Line::text(format!("… and {more} more")));
    }
    items
}

fn plural(count: usize, one: &str, many: &str) -> String {
    format!("{count} {}", if count == 1 { one } else { many })
}

fn root_text(ep: &Episode, n: &Notification, edited_at: Option<i64>) -> (String, String) {
    let mut counts = if ep.is_open() {
        let mut s = format!("{} firing", plural(ep.firing.len(), "alert", "alerts"));
        if !ep.resolved.is_empty() {
            s.push_str(&format!(", {} resolved", ep.resolved.len()));
        }
        s
    } else {
        format!("{} resolved", plural(ep.resolved.len(), "alert", "alerts"))
    };
    if let Some(at) = edited_at {
        counts.push_str(&format!(" · last notification {}", timestamp(at)));
    }

    let mut alerts: Vec<&Alert> = n.alerts.iter().collect();
    alerts.sort_by_key(|a| a.status == Status::Resolved);
    // A lone alert whose labels are all common has nothing to add.
    let items = if alerts.len() == 1 && n.truncated_alerts == 0 && is_plain(n, alerts[0]) {
        Vec::new()
    } else {
        listed(n, alerts, 0, ep.is_open())
    };

    let mut footers = Vec::new();
    if let Some(note) = reconcile_note(ep, n) {
        footers.push(Line::text(note));
    }
    if n.truncated_alerts > 0 {
        footers.push(Line::text(format!(
            "Alertmanager left {} out of this notification.",
            plural(n.truncated_alerts as usize, "alert", "alerts")
        )));
    }
    if let Some(url) = safe_url(&n.external_url) {
        footers.push(Line {
            plain: format!("Alertmanager: {url}"),
            html: format!("<a href=\"{}\">Alertmanager</a>", escape(url)),
        });
    }
    assemble(
        vec![headline(ep, n, true), Line::text(counts)],
        items,
        footers,
    )
}

/// Says when a message stands in for a notification that never arrived, so
/// a reader knows the times are when the service noticed, not when it
/// happened.
fn reconcile_note(ep: &Episode, n: &Notification) -> Option<&'static str> {
    match (n.origin, ep.is_open()) {
        (Origin::Webhook, _) => None,
        (Origin::Reconcile, true) => {
            Some("Found by reconcile: no notification arrived for this group.")
        }
        (Origin::Reconcile, false) => {
            Some("No resolve notification arrived: the group is gone from Alertmanager.")
        }
    }
}

fn is_plain(n: &Notification, a: &Alert) -> bool {
    a.labels
        .iter()
        .all(|(k, v)| n.common_labels.get(k) == Some(v))
        && (summary_of(&n.common_annotations).is_some() || summary_of(&a.annotations).is_none())
}

fn reply_text(ep: &Episode, n: &Notification, reply: &Reply) -> (String, String) {
    let pick = |fps: &[String]| -> (Vec<&Alert>, usize) {
        let found: Vec<&Alert> = n
            .alerts
            .iter()
            .filter(|a| fps.contains(&a.fingerprint))
            .collect();
        // Alerts that stopped without being reported are not in the payload.
        let missing = fps.len() - found.len().min(fps.len());
        (found, missing)
    };
    match reply {
        Reply::Joined(fps) => {
            let (found, missing) = pick(fps);
            let line = format!(
                "{} joined, {} now firing",
                plural(fps.len(), "more alert", "more alerts"),
                ep.firing.len()
            );
            assemble(
                vec![Line::text(line)],
                listed(n, found, missing, false),
                vec![],
            )
        }
        Reply::PartlyResolved(fps) => {
            let (found, missing) = pick(fps);
            let line = format!(
                "{} resolved, {} still firing",
                plural(fps.len(), "alert", "alerts"),
                ep.firing.len()
            );
            assemble(
                vec![Line::text(line)],
                listed(n, found, missing, false),
                vec![],
            )
        }
        Reply::Resolved => {
            let mut lines = vec![headline(ep, n, false)];
            lines.extend(reconcile_note(ep, n).map(Line::text));
            assemble(lines, vec![], vec![])
        }
    }
}

/// Escapes text for HTML content and for a double-quoted attribute.
fn escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
    out
}

/// Only http(s) URLs become links, so an alert cannot plant a `javascript:`
/// or `matrix:` link.
fn safe_url(url: &str) -> Option<&str> {
    let ok = (url.starts_with("https://") || url.starts_with("http://"))
        && !url.chars().any(|c| c.is_whitespace() || c.is_control());
    ok.then_some(url)
}

fn clip(s: &str, max_chars: usize) -> String {
    match s.char_indices().nth(max_chars) {
        None => s.to_string(),
        Some((at, _)) => format!("{}…", &s[..at]),
    }
}

fn duration(secs: i64) -> String {
    let s = secs.max(0);
    let (d, h, m) = (s / 86_400, s % 86_400 / 3600, s % 3600 / 60);
    match (d, h, m) {
        (0, 0, 0) => format!("{s}s"),
        (0, 0, m) => format!("{m}m"),
        (0, h, 0) => format!("{h}h"),
        (0, h, m) => format!("{h}h {m}m"),
        (d, 0, _) => format!("{d}d"),
        (d, h, _) => format!("{d}d {h}h"),
    }
}

/// Unix seconds to (year, month, day, hour, minute, second) in UTC. Done by
/// hand (the days-to-civil algorithm) to avoid a date crate for two formats.
fn civil(secs: i64) -> (i64, i64, i64, i64, i64, i64) {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day, rem / 3600, rem % 3600 / 60, rem % 60)
}

fn rfc3339(secs: i64) -> String {
    let (y, mo, d, h, mi, s) = civil(secs);
    format!("{y:04}-{mo:02}-{d:02}T{h:02}:{mi:02}:{s:02}Z")
}

fn timestamp(secs: i64) -> String {
    let (y, mo, d, h, mi, _) = civil(secs);
    format!("{y:04}-{mo:02}-{d:02} {h:02}:{mi:02} UTC")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::episodes::{Outcome, step};

    const T0: i64 = 1_767_261_600; // 2026-01-01T10:00:00Z

    fn alert(fp: &str, status: &str) -> Value {
        json!({
            "status": status,
            "labels": {"alertname": "HighLatency", "namespace": "shop", "pod": format!("web-{fp}")},
            "annotations": {"summary": "p99 latency above 2s"},
            "startsAt": "2026-01-01T10:00:00Z",
            "endsAt": "0001-01-01T00:00:00Z",
            "generatorURL": "https://prometheus.example.com/graph?g0.expr=up&g0.tab=1",
            "fingerprint": fp,
        })
    }

    fn notification(status: &str, alerts: Vec<Value>) -> Notification {
        serde_json::from_value(json!({
            "version": "4",
            "groupKey": "{}:{alertname=\"HighLatency\", namespace=\"shop\"}",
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

    fn run(prev: Option<&Episode>, n: &Notification, now: i64) -> Episode {
        match step(prev, n, now) {
            Outcome::Update { episode, .. } => episode,
            other => panic!("{other:?}"),
        }
    }

    fn alert_field(content: &Value) -> &Value {
        &content[format!("{FIELD_PREFIX}.alert")]
    }

    #[test]
    fn root_has_text_html_empty_mentions_and_the_field() {
        let n = notification("firing", vec![alert("1", "firing"), alert("2", "firing")]);
        let ep = run(None, &n, T0);
        let c = root(&ep, &n, MsgType::Text);
        assert_eq!(c["msgtype"], "m.text");
        assert_eq!(
            c["body"],
            "🔴 FIRING HighLatency (shop): p99 latency above 2s\n2 alerts firing\n\
             • pod=web-1\n• pod=web-2\nAlertmanager: https://alertmanager.example.com"
        );
        let html = c["formatted_body"].as_str().unwrap();
        assert!(html.starts_with("<strong>🔴 FIRING</strong> HighLatency (shop): p99"));
        assert!(html.contains("<ul><li>pod=web-1 <a href=\"https://prometheus.example.com/graph?g0.expr=up&amp;g0.tab=1\">source</a></li>"));
        assert_eq!(c["m.mentions"], json!({}));
        assert!(c.get("m.relates_to").is_none());

        let f = alert_field(&c);
        assert_eq!(f["version"], 1);
        assert_eq!(f["event"], "opened");
        assert_eq!(f["episode_id"], ep.id);
        assert_eq!(f["group_key"], n.group_key);
        assert_eq!(f["status"], "firing");
        assert_eq!(f["opened_at"], "2026-01-01T10:00:00Z");
        assert_eq!(f["closed_at"], Value::Null);
        assert_eq!(f["alerts"].as_array().unwrap().len(), 2);
        assert_eq!(f["alerts"][0]["labels"]["pod"], "web-1");
        assert_eq!(f["omitted_alerts"], 0);
    }

    #[test]
    fn alert_text_is_escaped_and_cannot_mention_or_embed() {
        let mut n = notification("firing", vec![alert("1", "firing")]);
        n.common_annotations.insert(
            "summary".into(),
            "<img src=\"mxc://x/y\"> @room <a href='https://example.com'>x</a> & more".into(),
        );
        n.alerts[0].labels.insert(
            "pod".into(),
            "<script>alert(1)</script>@admin:example.com".into(),
        );
        n.alerts[0].generator_url = "javascript:alert(1)".into();
        n.external_url = "https://alertmanager.example.com/\"><img src=x>".into();
        let ep = run(None, &n, T0);

        for c in [
            root(&ep, &n, MsgType::Text),
            edit(&ep, &n, "$root", MsgType::Text, T0)["m.new_content"].clone(),
        ] {
            let html = c["formatted_body"].as_str().unwrap();
            assert!(!html.contains("<img"), "{html}");
            assert!(!html.contains("<script"), "{html}");
            assert!(!html.contains("javascript:"), "{html}");
            assert!(html.contains("&lt;img src=&quot;mxc://x/y&quot;&gt; @room"));
            assert!(html.contains("&lt;a href=&#39;"));
            // The only tags are the ones this module writes.
            let tags: Vec<&str> = html
                .split('<')
                .skip(1)
                .map(|t| t.split(['>', ' ']).next().unwrap())
                .collect();
            for t in tags {
                assert!(
                    [
                        "strong", "/strong", "br", "ul", "/ul", "li", "/li", "a", "/a"
                    ]
                    .contains(&t),
                    "unexpected tag {t} in {html}"
                );
            }
            assert_eq!(c["m.mentions"], json!({}));
        }
    }

    #[test]
    fn reply_is_a_thread_message_falling_back_to_the_root() {
        let n1 = notification("firing", vec![alert("1", "firing")]);
        let ep = run(None, &n1, T0);
        let n2 = notification("firing", vec![alert("1", "firing"), alert("2", "firing")]);
        let ep = run(Some(&ep), &n2, T0 + 300);
        let r = Reply::Joined(vec!["2".into()]);
        let c = reply(&ep, &n2, &r, "$root", MsgType::Notice);
        assert_eq!(c["msgtype"], "m.notice");
        assert_eq!(c["body"], "1 more alert joined, 2 now firing\n• pod=web-2");
        assert_eq!(
            c["m.relates_to"],
            json!({
                "rel_type": "m.thread",
                "event_id": "$root",
                "is_falling_back": true,
                "m.in_reply_to": {"event_id": "$root"},
            })
        );
        assert_eq!(c["m.mentions"], json!({}));
        let f = alert_field(&c);
        assert_eq!(f["event"], "joined");
        assert_eq!(f["changed"], json!(["2"]));
        // The alert the message is about leads the list.
        assert_eq!(f["alerts"][0]["fingerprint"], "2");
        // No clock in a reply: the same inputs give the same bytes.
        assert_eq!(c, reply(&ep, &n2, &r, "$root", MsgType::Notice));
    }

    #[test]
    fn partial_resolve_counts_alerts_missing_from_the_payload() {
        let n1 = notification(
            "firing",
            vec![
                alert("1", "firing"),
                alert("2", "firing"),
                alert("3", "firing"),
            ],
        );
        let ep = run(None, &n1, T0);
        let n2 = notification("firing", vec![alert("1", "resolved"), alert("3", "firing")]);
        let ep = run(Some(&ep), &n2, T0 + 300);
        let r = Reply::PartlyResolved(vec!["1".into(), "2".into()]);
        let c = reply(&ep, &n2, &r, "$root", MsgType::Text);
        assert_eq!(
            c["body"],
            "2 alerts resolved, 1 still firing\n• pod=web-1\n• … and 1 more"
        );
    }

    #[test]
    fn resolve_edits_the_root_with_the_duration() {
        let n1 = notification("firing", vec![alert("1", "firing")]);
        let ep = run(None, &n1, T0);
        let n2 = notification("resolved", vec![alert("1", "resolved")]);
        let ep = run(Some(&ep), &n2, T0 + 14 * 60);

        let r = reply(&ep, &n2, &Reply::Resolved, "$root", MsgType::Text);
        assert_eq!(r["body"], "🟢 RESOLVED HighLatency (shop) after 14m");

        let e = edit(&ep, &n2, "$root", MsgType::Text, T0 + 14 * 60);
        assert_eq!(
            e["m.relates_to"],
            json!({"rel_type": "m.replace", "event_id": "$root"})
        );
        let new = &e["m.new_content"];
        assert_eq!(
            new["body"],
            "🟢 RESOLVED HighLatency (shop) after 14m: p99 latency above 2s\n\
             1 alert resolved · last notification 2026-01-01 10:14 UTC\n\
             • pod=web-1\n\
             Alertmanager: https://alertmanager.example.com"
        );
        assert_eq!(e["body"], format!("* {}", new["body"].as_str().unwrap()));
        assert_eq!(e["m.mentions"], json!({}));
        assert_eq!(new["m.mentions"], json!({}));
        assert!(new.get("m.relates_to").is_none());
        // The field is in the replacement only.
        assert!(e.get(format!("{FIELD_PREFIX}.alert")).is_none());
        let f = alert_field(new);
        assert_eq!(f["status"], "resolved");
        assert_eq!(f["closed_at"], "2026-01-01T10:14:00Z");
    }

    #[test]
    fn long_lists_are_cut_in_the_text_and_say_so() {
        let alerts = (0..25).map(|i| alert(&i.to_string(), "firing")).collect();
        let mut n = notification("firing", alerts);
        n.truncated_alerts = 5;
        let ep = run(None, &n, T0);
        let c = root(&ep, &n, MsgType::Text);
        let body = c["body"].as_str().unwrap();
        assert_eq!(body.matches("• pod=").count(), 10);
        assert!(body.contains("• … and 15 more"));
        assert!(body.contains("Alertmanager left 5 alerts out of this notification."));
        assert_eq!(alert_field(&c)["truncated_alerts"], 5);
    }

    #[test]
    fn content_stays_under_the_event_size_limit() {
        let alerts: Vec<Value> = (0..400)
            .map(|i| {
                let mut a = alert(&format!("{i:016x}"), "firing");
                a["annotations"]["description"] = "x".repeat(5000).into();
                a
            })
            .collect();
        let n = notification("firing", alerts);
        let ep = run(None, &n, T0);
        for c in [
            root(&ep, &n, MsgType::Text),
            reply(&ep, &n, &Reply::Resolved, "$root", MsgType::Text),
            edit(&ep, &n, "$root", MsgType::Text, T0),
        ] {
            let size = c.to_string().len();
            assert!(size <= MAX_CONTENT_BYTES, "{size}");
            let f = c
                .get("m.new_content")
                .map(alert_field)
                .unwrap_or_else(|| alert_field(&c));
            let kept = f["alerts"].as_array().unwrap().len();
            assert!(kept > 0 && kept < 400, "{kept}");
            assert_eq!(f["omitted_alerts"], 400 - kept);
            // Annotations are clipped, with a mark.
            let d = f["alerts"][0]["annotations"]["description"]
                .as_str()
                .unwrap();
            assert_eq!(d.chars().count(), MAX_ANNOTATION_CHARS + 1);
        }
    }

    #[test]
    fn group_without_alertname_or_summary_still_reads() {
        let n: Notification = serde_json::from_value(json!({
            "groupKey": "{}:{}",
            "status": "firing",
            "alerts": [{"status": "firing", "fingerprint": "abc", "annotations": {"description": "disk full\nmore detail"}}],
        }))
        .unwrap();
        let ep = run(None, &n, T0);
        let c = root(&ep, &n, MsgType::Text);
        assert_eq!(
            c["body"],
            "🔴 FIRING alerts\n1 alert firing\n• abc: disk full"
        );
    }

    #[test]
    fn durations_and_times() {
        assert_eq!(duration(45), "45s");
        assert_eq!(duration(14 * 60 + 59), "14m");
        assert_eq!(duration(2 * 3600), "2h");
        assert_eq!(duration(2 * 3600 + 5 * 60), "2h 5m");
        assert_eq!(duration(3 * 86_400 + 4 * 3600 + 60), "3d 4h");
        assert_eq!(duration(-5), "0s");
        assert_eq!(rfc3339(0), "1970-01-01T00:00:00Z");
        assert_eq!(rfc3339(951_782_400), "2000-02-29T00:00:00Z");
        assert_eq!(rfc3339(1_798_761_599), "2026-12-31T23:59:59Z");
        assert_eq!(timestamp(T0), "2026-01-01 10:00 UTC");
    }

    #[test]
    fn clip_respects_character_boundaries() {
        assert_eq!(clip("héllo", 2), "hé…");
        assert_eq!(clip("héllo", 5), "héllo");
    }
}
