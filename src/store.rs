//! SQLite state: episodes, and a record of every message sent.
//!
//! One connection behind a mutex, used from `spawn_blocking`. The tables are
//! tiny and there is one writer, so there is no pool.

use std::path::Path;
use std::sync::{Arc, Mutex};

use rusqlite::{Connection, OptionalExtension, params};

use crate::episodes::{Episode, Labels};

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("database: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("stored episode is not valid JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("database task failed: {0}")]
    Task(String),
}

/// An episode together with where its thread lives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stored {
    pub episode: Episode,
    pub room: String,
    pub root_event_id: String,
}

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS episodes (
    id            TEXT PRIMARY KEY,
    group_key     TEXT NOT NULL,
    receiver      TEXT NOT NULL,
    room          TEXT NOT NULL,
    root_event_id TEXT NOT NULL,
    opened_at     INTEGER NOT NULL,
    last_seen     INTEGER NOT NULL,
    closed_at     INTEGER,
    group_labels  TEXT NOT NULL,
    firing        TEXT NOT NULL,
    resolved      TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS episodes_by_group ON episodes (group_key, opened_at);
CREATE TABLE IF NOT EXISTS sends (
    txn_id     TEXT PRIMARY KEY,
    episode_id TEXT NOT NULL,
    event_id   TEXT NOT NULL,
    sent_at    INTEGER NOT NULL
);
";

fn select(
    c: &Connection,
    filter: &str,
    params: &[&dyn rusqlite::ToSql],
) -> Result<Vec<Stored>, StoreError> {
    let sql = format!(
        "SELECT id, group_key, receiver, room, root_event_id, opened_at, last_seen,
                closed_at, group_labels, firing, resolved
         FROM episodes {filter}"
    );
    let mut statement = c.prepare(&sql)?;
    let rows = statement.query_map(params, |r| {
        Ok((
            Episode {
                id: r.get(0)?,
                group_key: r.get(1)?,
                receiver: r.get(2)?,
                opened_at: r.get(5)?,
                last_seen: r.get(6)?,
                closed_at: r.get(7)?,
                group_labels: Default::default(),
                firing: Default::default(),
                resolved: Default::default(),
            },
            r.get::<_, String>(3)?,
            r.get::<_, String>(4)?,
            r.get::<_, String>(8)?,
            r.get::<_, String>(9)?,
            r.get::<_, String>(10)?,
        ))
    })?;
    let mut found = Vec::new();
    for row in rows {
        let (mut episode, room, root_event_id, labels, firing, resolved) = row?;
        // Labels are stored as JSON with sorted keys, so equal label sets
        // are equal strings and can be compared in SQL.
        episode.group_labels = serde_json::from_str(&labels)?;
        episode.firing = serde_json::from_str(&firing)?;
        episode.resolved = serde_json::from_str(&resolved)?;
        found.push(Stored {
            episode,
            room,
            root_event_id,
        });
    }
    Ok(found)
}

#[derive(Clone)]
pub struct Store {
    conn: Arc<Mutex<Connection>>,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        Self::init(Connection::open(path)?)
    }

    pub fn open_in_memory() -> Result<Self, StoreError> {
        Self::init(Connection::open_in_memory()?)
    }

    fn init(conn: Connection) -> Result<Self, StoreError> {
        // WAL keeps a crash mid-write from corrupting the file. `synchronous`
        // stays at FULL: the webhook is answered only after a save, and that
        // answer must mean the save is on disk.
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.execute_batch(SCHEMA)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    async fn call<T, F>(&self, f: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> Result<T, StoreError> + Send + 'static,
    {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            // A poisoned lock means another call panicked; the connection
            // itself is still usable.
            let guard = conn.lock().unwrap_or_else(|e| e.into_inner());
            f(&guard)
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    /// The open episode for this group, or else the most recently closed one.
    pub async fn latest(&self, group_key: &str) -> Result<Option<Stored>, StoreError> {
        let group_key = group_key.to_string();
        self.call(move |c| {
            let mut found = select(
                c,
                "WHERE group_key = ?1
                 ORDER BY closed_at IS NULL DESC, opened_at DESC, rowid DESC LIMIT 1",
                params![group_key],
            )?;
            Ok(found.pop())
        })
        .await
    }

    /// Every open episode.
    pub async fn open_episodes(&self) -> Result<Vec<Stored>, StoreError> {
        self.call(|c| select(c, "WHERE closed_at IS NULL ORDER BY opened_at", params![]))
            .await
    }

    /// An open episode that reconcile opened for this receiver and these
    /// group labels and that no notification has claimed yet (it has no
    /// `groupKey`). The webhook looks here before opening a thread, or a
    /// group found by reconcile would get a second one.
    pub async fn unclaimed(
        &self,
        receiver: &str,
        group_labels: &Labels,
    ) -> Result<Option<Stored>, StoreError> {
        let receiver = receiver.to_string();
        let labels = serde_json::to_string(group_labels)?;
        self.call(move |c| {
            let mut found = select(
                c,
                "WHERE closed_at IS NULL AND group_key = '' AND receiver = ?1
                 AND group_labels = ?2 ORDER BY opened_at DESC LIMIT 1",
                params![receiver, labels],
            )?;
            Ok(found.pop())
        })
        .await
    }

    pub async fn save(&self, stored: &Stored) -> Result<(), StoreError> {
        let s = stored.clone();
        self.call(move |c| {
            let e = &s.episode;
            c.execute(
                "INSERT INTO episodes (id, group_key, receiver, room, root_event_id, opened_at,
                                       last_seen, closed_at, group_labels, firing, resolved)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
                 ON CONFLICT (id) DO UPDATE SET
                    group_key = excluded.group_key,
                    last_seen = excluded.last_seen, closed_at = excluded.closed_at,
                    firing = excluded.firing, resolved = excluded.resolved",
                params![
                    e.id,
                    e.group_key,
                    e.receiver,
                    s.room,
                    s.root_event_id,
                    e.opened_at,
                    e.last_seen,
                    e.closed_at,
                    serde_json::to_string(&e.group_labels)?,
                    serde_json::to_string(&e.firing)?,
                    serde_json::to_string(&e.resolved)?,
                ],
            )?;
            Ok(())
        })
        .await
    }

    /// The event ID of a message already sent under this transaction ID.
    pub async fn sent(&self, txn_id: &str) -> Result<Option<String>, StoreError> {
        let txn_id = txn_id.to_string();
        self.call(move |c| {
            Ok(c.query_row(
                "SELECT event_id FROM sends WHERE txn_id = ?1",
                params![txn_id],
                |r| r.get(0),
            )
            .optional()?)
        })
        .await
    }

    pub async fn record_send(
        &self,
        txn_id: &str,
        episode_id: &str,
        event_id: &str,
        now: i64,
    ) -> Result<(), StoreError> {
        let (txn_id, episode_id, event_id) = (
            txn_id.to_string(),
            episode_id.to_string(),
            event_id.to_string(),
        );
        self.call(move |c| {
            c.execute(
                "INSERT OR REPLACE INTO sends (txn_id, episode_id, event_id, sent_at)
                 VALUES (?1, ?2, ?3, ?4)",
                params![txn_id, episode_id, event_id, now],
            )?;
            Ok(())
        })
        .await
    }

    /// Drops closed episodes and send records older than `before`. Open
    /// episodes are kept however old: their thread is still in use.
    pub async fn prune(&self, before: i64) -> Result<usize, StoreError> {
        self.call(move |c| {
            let episodes = c.execute(
                "DELETE FROM episodes WHERE closed_at IS NOT NULL AND closed_at < ?1",
                params![before],
            )?;
            let sends = c.execute(
                "DELETE FROM sends WHERE sent_at < ?1
                 AND episode_id NOT IN (SELECT id FROM episodes)",
                params![before],
            )?;
            Ok(episodes + sends)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stored(id: &str, opened_at: i64, closed_at: Option<i64>) -> Stored {
        Stored {
            episode: Episode {
                id: id.into(),
                group_key: "{}:{alertname=\"X\"}".into(),
                receiver: "pager".into(),
                group_labels: [("alertname".to_string(), "X".to_string())].into(),
                opened_at,
                last_seen: opened_at,
                closed_at,
                firing: ["a".to_string(), "b".to_string()].into(),
                resolved: ["c".to_string()].into(),
            },
            room: "!room:example.com".into(),
            root_event_id: format!("$root-{id}"),
        }
    }

    #[tokio::test]
    async fn episodes_round_trip_and_update() {
        let store = Store::open_in_memory().unwrap();
        assert_eq!(store.latest("{}:{alertname=\"X\"}").await.unwrap(), None);

        let mut s = stored("e1", 100, None);
        store.save(&s).await.unwrap();
        assert_eq!(
            store.latest(&s.episode.group_key).await.unwrap(),
            Some(s.clone())
        );

        s.episode.closed_at = Some(200);
        s.episode.last_seen = 200;
        s.episode.firing.clear();
        store.save(&s).await.unwrap();
        assert_eq!(store.latest(&s.episode.group_key).await.unwrap(), Some(s));
        assert_eq!(store.latest("other").await.unwrap(), None);
    }

    #[tokio::test]
    async fn latest_prefers_the_open_episode_then_the_newest() {
        let store = Store::open_in_memory().unwrap();
        store.save(&stored("old", 100, Some(150))).await.unwrap();
        store.save(&stored("newer", 300, Some(350))).await.unwrap();
        let key = stored("x", 0, None).episode.group_key;
        assert_eq!(
            store.latest(&key).await.unwrap().unwrap().episode.id,
            "newer"
        );
        store.save(&stored("open", 200, None)).await.unwrap();
        assert_eq!(
            store.latest(&key).await.unwrap().unwrap().episode.id,
            "open"
        );
    }

    #[tokio::test]
    async fn open_episodes_and_unclaimed_ones_are_found() {
        let store = Store::open_in_memory().unwrap();
        store.save(&stored("closed", 100, Some(150))).await.unwrap();
        store.save(&stored("open", 200, None)).await.unwrap();
        let mut reconciled = stored("reconciled", 300, None);
        reconciled.episode.group_key = String::new();
        store.save(&reconciled).await.unwrap();

        let open = store.open_episodes().await.unwrap();
        let ids: Vec<&str> = open.iter().map(|s| s.episode.id.as_str()).collect();
        assert_eq!(ids, ["open", "reconciled"]);

        let labels = reconciled.episode.group_labels.clone();
        let found = store.unclaimed("pager", &labels).await.unwrap().unwrap();
        assert_eq!(found.episode.id, "reconciled");
        assert_eq!(store.unclaimed("email", &labels).await.unwrap(), None);
        assert_eq!(
            store.unclaimed("pager", &Default::default()).await.unwrap(),
            None
        );

        // Once a notification names it, it is no longer up for adoption.
        reconciled.episode.group_key = "{}:{alertname=\"X\"}".into();
        store.save(&reconciled).await.unwrap();
        assert_eq!(store.unclaimed("pager", &labels).await.unwrap(), None);
    }

    #[tokio::test]
    async fn sends_are_recorded_and_pruned_with_their_episode() {
        let store = Store::open_in_memory().unwrap();
        assert_eq!(store.sent("t1").await.unwrap(), None);
        store.save(&stored("closed", 100, Some(150))).await.unwrap();
        store.save(&stored("open", 100, None)).await.unwrap();
        store.record_send("t1", "closed", "$a", 100).await.unwrap();
        store.record_send("t2", "open", "$b", 100).await.unwrap();
        assert_eq!(store.sent("t1").await.unwrap().as_deref(), Some("$a"));

        store.prune(1000).await.unwrap();
        assert_eq!(store.sent("t1").await.unwrap(), None);
        // An open episode keeps its records, so its root is never re-sent.
        assert_eq!(store.sent("t2").await.unwrap().as_deref(), Some("$b"));
    }
}
