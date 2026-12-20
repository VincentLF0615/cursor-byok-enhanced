//! Initializes and configures SQLite storage.
use std::{str::FromStr, time::Duration};

use sqlx::{
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
    SqlitePool,
};

use crate::Result;

use super::{migrations, writer::WriteCoordinator};

#[derive(Clone)]
pub struct Store {
    pub(crate) pool: SqlitePool,
    pub(crate) writes: WriteCoordinator,
    /// True for the in-memory light mode. Recording, trace collection and
    /// diagnostics key off this flag so the normal mode path stays untouched.
    lite: bool,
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
        if in_memory {
            // The in-memory database lives exactly as long as its connection.
            // A single connection pinned for the process lifetime both keeps
            // the schema alive and avoids SQLite shared-cache table locks,
            // which return SQLITE_LOCKED without honouring busy_timeout when
            // concurrent connections read and write the same table.
            options = options
                .create_if_missing(false)
                .journal_mode(SqliteJournalMode::Memory)
                .synchronous(SqliteSynchronous::Normal)
                .shared_cache(true);
            pool = pool
                .min_connections(1)
                .idle_timeout(None::<Duration>)
                .max_lifetime(None::<Duration>);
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
        Ok(Self {
            pool,
            writes: WriteCoordinator::default(),
            lite: in_memory,
        })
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
}
