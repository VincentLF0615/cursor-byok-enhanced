//! Initializes and configures SQLite storage.
use std::{
    str::FromStr,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use sqlx::{
    sqlite::{
        SqliteConnectOptions, SqliteConnection, SqliteJournalMode, SqlitePoolOptions,
        SqliteSynchronous,
    },
    Connection, SqlitePool,
};

use crate::Result;

use super::{migrations, writer::WriteCoordinator};

/// Distinguishes multiple in-memory databases created in one process (tests,
/// desktop plus headless in the same binary family). The name, not just the
/// shared-cache flag, is what lets a replacement connection open the same
/// database.
static LITE_DATABASE_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Clone)]
pub struct Store {
    pub(crate) pool: SqlitePool,
    pub(crate) writes: WriteCoordinator,
    /// True for the in-memory light mode. Recording, trace collection and
    /// diagnostics key off this flag so the normal mode path stays untouched.
    lite: bool,
    /// A dedicated connection that keeps the named shared in-memory database
    /// alive for the whole process lifetime. Without it, a pool connection
    /// replacement (for example after a cancelled query leaves a connection
    /// inconsistent and SQLx discards it) opens a brand-new empty in-memory
    /// database and every query fails with `no such table`.
    #[allow(dead_code)]
    lite_anchor: Option<Arc<parking_lot::Mutex<SqliteConnection>>>,
}

impl Store {
    pub async fn connect(database_url: &str) -> Result<Self> {
        Self::connect_mode(database_url, false).await
    }

    /// Lite mode keeps the whole database in process memory. The schema,
    /// migrations and every query stay identical; only the backing store
    /// changes, so no session data or call log reaches disk.
    pub async fn connect_lite() -> Result<Self> {
        Self::connect_mode("sqlite::memory:", true).await
    }

    pub fn is_lite(&self) -> bool {
        self.lite
    }

    async fn connect_mode(database_url: &str, in_memory: bool) -> Result<Self> {
        let mut options = SqliteConnectOptions::from_str(database_url)?
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));
        let mut pool = SqlitePoolOptions::new().max_connections(if in_memory { 1 } else { 8 });
        let mut lite_anchor = None;
        if in_memory {
            // A single connection pinned for the process lifetime keeps the
            // schema alive and avoids SQLite shared-cache table locks (which
            // return SQLITE_LOCKED without honouring busy_timeout when
            // concurrent connections read and write the same table). A stable
            // shared name plus an anchor connection keep the database itself
            // alive if SQLx ever discards and reopens the pool connection.
            let name = format!(
                "file:magpie-lite-{}-{}?mode=memory&cache=shared",
                std::process::id(),
                LITE_DATABASE_SEQ.fetch_add(1, Ordering::Relaxed)
            );
            options = options
                .filename(name)
                .create_if_missing(false)
                .journal_mode(SqliteJournalMode::Memory)
                .synchronous(SqliteSynchronous::Normal)
                .shared_cache(true);
            pool = pool
                .min_connections(1)
                .idle_timeout(None::<Duration>)
                .max_lifetime(None::<Duration>);
            lite_anchor = Some(Arc::new(parking_lot::Mutex::new(
                SqliteConnection::connect_with(&options).await?,
            )));
        } else {
            options = options
                .create_if_missing(true)
                .journal_mode(SqliteJournalMode::Wal)
                .synchronous(SqliteSynchronous::Normal)
                .pragma("cache_size", "-8192")
                .pragma("mmap_size", "67108864");
        }
        let database_path = options.get_filename().to_owned();
        let pool = pool.connect_with(options).await?;
        migrations::run(&pool, &database_path, in_memory).await?;
        let store = Self {
            pool,
            writes: WriteCoordinator::default(),
            lite: in_memory,
            lite_anchor,
        };
        if !in_memory {
            // Older engines stored request bodies, response chunks and Cursor
            // trace payloads. Drop those leftovers. llm_calls metadata and the
            // session tables stay.
            store.clear_statistics_storage().await?;
        }
        Ok(store)
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn lite_store_serializes_concurrent_reads_and_writes_on_one_connection() {
        let store = Store::connect_lite().await.unwrap();
        assert!(store.is_lite());
        let mut tasks = Vec::new();
        for index in 0..8 {
            let store = store.clone();
            tasks.push(tokio::spawn(async move {
                for round in 0..25 {
                    store
                        .set_detailed_logging((index + round) % 2 == 0)
                        .await
                        .unwrap();
                    store.detailed_logging().await.unwrap();
                    let hash = format!("hash-{index}-{round}");
                    store
                        .set_bridge_default_model_hash(Some(&hash))
                        .await
                        .unwrap();
                    store.bridge_default_model_hash().await.unwrap();
                }
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(store.pool().size(), 1);
    }

    #[tokio::test]
    async fn lite_store_keeps_schema_and_data_when_the_pool_replaces_its_connection() {
        let store = Store::connect_lite().await.unwrap();
        store.set_detailed_logging(true).await.unwrap();
        assert!(store.detailed_logging().await.unwrap());

        // Force SQLx to close the pool's only connection and open a
        // replacement on the next query, like it does after a cancelled query
        // leaves a connection inconsistent.
        let connection = store.pool().acquire().await.unwrap();
        connection.close().await.unwrap();

        assert!(
            store.detailed_logging().await.unwrap(),
            "replacement connection must open the same named in-memory database"
        );
        assert_eq!(store.pool().size(), 1);
    }
}
