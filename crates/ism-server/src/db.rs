//! PostgreSQL state database: connection, migrations, write transactions, settings and audit
//! helpers.
//!
//! Every write transaction that reads before it writes takes a transaction-scoped advisory lock
//! on a named scope (`begin_write`). Scopes are as narrow as the data they protect (one peer, one
//! share, one operation), so unrelated work never waits for each other. Plain row locks
//! (`SELECT .. FOR UPDATE`) and unique constraints cover the rest.

use std::time::{Duration, Instant};

use chrono::{DateTime, SecondsFormat, Utc};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{PgPool, Postgres, Transaction};

const SLOW_WRITER_HOLD: Duration = Duration::from_millis(250);
const SLOW_WRITER_WAIT: Duration = Duration::from_secs(1);
const POOL_SIZE: u32 = 24;

/// Locks a named scope until the transaction ends. Two transactions with the same scope run one
/// after the other; different scopes never wait for each other.
pub(crate) async fn lock_scope(conn: &mut sqlx::PgConnection, scope: &str) -> sqlx::Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(scope)
        .execute(conn)
        .await?;
    Ok(())
}

/// Begins a transaction that holds the named scope lock for its whole life.
pub(crate) async fn begin_write(
    pool: &PgPool,
    scope: &str,
) -> sqlx::Result<Transaction<'static, Postgres>> {
    let mut tx = pool.begin().await?;
    lock_scope(&mut tx, scope).await?;
    Ok(tx)
}

/// Begins a read-only transaction whose statements all see one consistent snapshot.
#[cfg(test)]
pub(crate) async fn begin_read_snapshot(
    pool: &PgPool,
) -> sqlx::Result<Transaction<'static, Postgres>> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

/// One write transaction, with pool/lock wait separated from body and commit.
/// Dropping an unfinished clock also reports errors or cancellation without logging input data.
pub(crate) struct WriterClock {
    op: &'static str,
    items: u64,
    started: Instant,
    pooled: Option<Instant>,
    locked: Option<Instant>,
    committing: Option<Instant>,
    finished: Option<Instant>,
    stage: &'static str,
}

impl WriterClock {
    pub(crate) fn start(op: &'static str, items: u64) -> Self {
        Self {
            op,
            items,
            started: Instant::now(),
            pooled: None,
            locked: None,
            committing: None,
            finished: None,
            stage: "pool",
        }
    }

    pub(crate) async fn acquire(
        &mut self,
        pool: &PgPool,
    ) -> sqlx::Result<sqlx::pool::PoolConnection<Postgres>> {
        let result = pool.acquire().await;
        if result.is_ok() {
            self.pooled = Some(Instant::now());
            self.stage = "begin";
        } else {
            self.report(false);
        }
        result
    }

    pub(crate) async fn begin<'a>(
        &mut self,
        conn: &'a mut sqlx::PgConnection,
        scope: &str,
    ) -> sqlx::Result<Transaction<'a, Postgres>> {
        let result = async {
            let mut tx = sqlx::Connection::begin(conn).await?;
            lock_scope(&mut tx, scope).await?;
            Ok(tx)
        }
        .await;
        if result.is_ok() {
            self.locked = Some(Instant::now());
            self.stage = "body";
        } else {
            self.report(false);
        }
        result
    }

    pub(crate) fn items(&mut self, items: u64) {
        self.items = items;
    }

    pub(crate) async fn commit(&mut self, tx: Transaction<'_, Postgres>) -> sqlx::Result<()> {
        self.committing = Some(Instant::now());
        self.stage = "commit";
        let result = tx.commit().await;
        self.report(result.is_ok());
        result
    }

    fn times(&self, end: Instant) -> [Duration; 4] {
        let pooled = self.pooled.unwrap_or(end);
        let locked = self.locked.unwrap_or(end);
        let committing = self.committing.unwrap_or(end);
        [
            pooled.duration_since(self.started),
            if self.pooled.is_some() {
                locked.duration_since(pooled)
            } else {
                Duration::ZERO
            },
            if self.locked.is_some() {
                committing.duration_since(locked)
            } else {
                Duration::ZERO
            },
            if self.committing.is_some() {
                end.duration_since(committing)
            } else {
                Duration::ZERO
            },
        ]
    }

    fn report(&mut self, success: bool) {
        self.report_at(Instant::now(), success);
    }

    fn report_at(&mut self, end: Instant, success: bool) {
        self.finished = Some(end);
        let [pool, begin, body, commit] = self.times(end);
        let (pool_wait_ms, begin_wait_ms, body_ms, commit_ms) = (
            pool.as_millis() as u64,
            begin.as_millis() as u64,
            body.as_millis() as u64,
            commit.as_millis() as u64,
        );
        let stage = if success { "complete" } else { self.stage };
        if !success {
            tracing::warn!(
                op = self.op,
                items = self.items,
                stage,
                pool_wait_ms,
                begin_wait_ms,
                body_ms,
                commit_ms,
                "database write failed or abandoned"
            );
        } else if pool + begin >= SLOW_WRITER_WAIT || body + commit >= SLOW_WRITER_HOLD {
            tracing::warn!(
                op = self.op,
                items = self.items,
                stage,
                pool_wait_ms,
                begin_wait_ms,
                body_ms,
                commit_ms,
                "slow database write"
            );
        } else {
            tracing::debug!(
                op = self.op,
                items = self.items,
                stage,
                pool_wait_ms,
                begin_wait_ms,
                body_ms,
                commit_ms,
                "database write"
            );
        }
    }
}

impl Drop for WriterClock {
    fn drop(&mut self) {
        if self.finished.is_none() {
            self.report(false);
        }
    }
}

/// Connects to the state database, applies the schema and removes expired staging data.
pub async fn connect_url(url: &str) -> anyhow::Result<PgPool> {
    let options: PgConnectOptions = url.parse()?;
    connect_options(options, POOL_SIZE).await
}

async fn connect_options(options: PgConnectOptions, max: u32) -> anyhow::Result<PgPool> {
    let pool = PgPoolOptions::new()
        .max_connections(max)
        .acquire_timeout(Duration::from_secs(30))
        .connect_with(options)
        .await?;
    let collation: String =
        sqlx::query_scalar("SELECT datcollate FROM pg_database WHERE datname=current_database()")
            .fetch_one(&pool)
            .await?;
    // Path ordering and range scans must match byte order on every installation.
    anyhow::ensure!(
        collation == "C" || collation == "POSIX",
        "the database uses the {collation:?} collation; create it with LOCALE 'C' and ENCODING 'UTF8' \
         (for the postgres image: POSTGRES_INITDB_ARGS=--locale=C --encoding=UTF8)"
    );
    sqlx::migrate!("./migrations").run(&pool).await?;
    // Unexpired staging might belong to another active connection. It stays unreadable;
    // expiry prevents its publication and makes cleanup safe without stealing its lease.
    sqlx::query("DELETE FROM folder_review_manifests WHERE expires_at <= $1")
        .bind(now())
        .execute(&pool)
        .await?;
    Ok(pool)
}

/// Test databases: each test directory gets its own database cloned from a migrated template, and
/// reconnecting with the same directory reaches the same database (restart tests).
#[cfg(test)]
pub async fn connect(dir: &std::path::Path) -> anyhow::Result<PgPool> {
    let options = harness::database_for(dir).await?;
    connect_options(options, 5).await
}

#[cfg(test)]
mod harness {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::str::FromStr;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Mutex, OnceLock};
    use std::time::Duration;

    use sqlx::postgres::PgConnectOptions;
    use sqlx::{Connection, PgConnection};

    static TEMPLATE: tokio::sync::OnceCell<String> = tokio::sync::OnceCell::const_new();
    static DATABASES: Mutex<Option<HashMap<PathBuf, String>>> = Mutex::new(None);
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    static CLEANER: OnceLock<()> = OnceLock::new();
    static PENDING: Mutex<Vec<(PathBuf, String)>> = Mutex::new(Vec::new());

    const STALE_AFTER_SECS: u64 = 2 * 3600;

    fn admin_options() -> anyhow::Result<PgConnectOptions> {
        let url = std::env::var("ISM_TEST_DATABASE_URL").map_err(|_| {
            anyhow::anyhow!(
                "ISM_TEST_DATABASE_URL is not set; run scripts/test-postgres.sh start and export \
                 the URL it prints"
            )
        })?;
        Ok(PgConnectOptions::from_str(&url)?)
    }

    fn unix_now() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0)
    }

    async fn template_name() -> anyhow::Result<&'static String> {
        TEMPLATE
            .get_or_try_init(|| async {
                let admin = admin_options()?;
                let mut conn = PgConnection::connect_with(&admin).await?;
                sqlx::query("SELECT pg_advisory_lock(7000001)")
                    .execute(&mut conn)
                    .await?;
                let mut hash: u64 = 0xcbf29ce484222325;
                // Databases are created with the C locale; keep them apart from older templates.
                for byte in b"locale=C" {
                    hash = (hash ^ u64::from(*byte)).wrapping_mul(0x100000001b3);
                }
                for migration in sqlx::migrate!("./migrations").iter() {
                    for byte in migration.sql.as_str().as_bytes() {
                        hash = (hash ^ u64::from(*byte)).wrapping_mul(0x100000001b3);
                    }
                }
                let name = format!("ism_tpl_{hash:016x}");
                let exists: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)",
                )
                .bind(&name)
                .fetch_one(&mut conn)
                .await?;
                if !exists {
                    let staging = format!("ism_tplbuild_{}", std::process::id());
                    sqlx::query(sqlx::AssertSqlSafe(format!(
                        "DROP DATABASE IF EXISTS \"{staging}\" WITH (FORCE)"
                    )))
                    .execute(&mut conn)
                    .await?;
                    sqlx::query(sqlx::AssertSqlSafe(format!(
                        "CREATE DATABASE \"{staging}\" TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'"
                    )))
                    .execute(&mut conn)
                    .await?;
                    let mut built =
                        PgConnection::connect_with(&admin.clone().database(&staging)).await?;
                    sqlx::migrate!("./migrations").run(&mut built).await?;
                    built.close().await?;
                    sqlx::query(sqlx::AssertSqlSafe(format!(
                        "ALTER DATABASE \"{staging}\" RENAME TO \"{name}\""
                    )))
                    .execute(&mut conn)
                    .await?;
                }
                sqlx::query("SELECT pg_advisory_unlock(7000001)")
                    .execute(&mut conn)
                    .await?;
                drop_stale(&mut conn).await?;
                conn.close().await?;
                Ok::<_, anyhow::Error>(name)
            })
            .await
    }

    async fn drop_stale(conn: &mut PgConnection) -> anyhow::Result<()> {
        let names: Vec<String> =
            sqlx::query_scalar("SELECT datname FROM pg_database WHERE datname LIKE 'ism_test_%'")
                .fetch_all(&mut *conn)
                .await?;
        let cutoff = unix_now().saturating_sub(STALE_AFTER_SECS);
        for name in names {
            let created = name
                .split('_')
                .nth(2)
                .and_then(|part| part.parse::<u64>().ok())
                .unwrap_or(0);
            if created < cutoff {
                let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)"
                )))
                .execute(&mut *conn)
                .await;
            }
        }
        Ok(())
    }

    pub(super) async fn database_for(dir: &Path) -> anyhow::Result<PgConnectOptions> {
        let admin = admin_options()?;
        let key = dir.to_path_buf();
        if let Some(name) = DATABASES
            .lock()
            .unwrap()
            .get_or_insert_with(HashMap::new)
            .get(&key)
        {
            return Ok(admin.database(name));
        }
        let template = template_name().await?;
        let name = format!(
            "ism_test_{}_{}_{}",
            unix_now(),
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        let mut conn = PgConnection::connect_with(&admin).await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE DATABASE \"{name}\" TEMPLATE \"{template}\""
        )))
        .execute(&mut conn)
        .await?;
        conn.close().await?;
        DATABASES
            .lock()
            .unwrap()
            .get_or_insert_with(HashMap::new)
            .insert(key.clone(), name.clone());
        PENDING.lock().unwrap().push((key, name.clone()));
        start_cleaner(admin.clone());
        Ok(admin.database(&name))
    }

    /// Drops a test database once its temporary directory is gone, so a full run never holds
    /// hundreds of databases at once.
    fn start_cleaner(admin: PgConnectOptions) {
        CLEANER.get_or_init(|| {
            std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("cleanup runtime");
                loop {
                    std::thread::sleep(Duration::from_millis(750));
                    let finished: Vec<(PathBuf, String)> = {
                        let mut pending = PENDING.lock().unwrap();
                        let (gone, keep): (Vec<_>, Vec<_>) =
                            pending.drain(..).partition(|(dir, _)| !dir.exists());
                        *pending = keep;
                        gone
                    };
                    if finished.is_empty() {
                        continue;
                    }
                    runtime.block_on(async {
                        let Ok(mut conn) = PgConnection::connect_with(&admin).await else {
                            return;
                        };
                        for (dir, name) in finished {
                            DATABASES
                                .lock()
                                .unwrap()
                                .get_or_insert_with(HashMap::new)
                                .remove(&dir);
                            let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
                                "DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)"
                            )))
                            .execute(&mut conn)
                            .await;
                        }
                        let _ = conn.close().await;
                    });
                }
            });
        });
    }
}

pub fn ts(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Millis, true)
}

pub fn now() -> String {
    ts(Utc::now())
}

pub fn parse_ts(raw: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw)
        .ok()
        .map(|t| t.with_timezone(&Utc))
}

pub async fn get_setting(pool: &PgPool, key: &str) -> sqlx::Result<Option<String>> {
    sqlx::query_scalar("SELECT value FROM settings WHERE key = $1")
        .bind(key)
        .fetch_optional(pool)
        .await
}

pub async fn set_setting(pool: &PgPool, key: &str, value: &str) -> sqlx::Result<()> {
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ($1, $2)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    )
    .bind(key)
    .bind(value)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn audit(pool: &PgPool, actor: &str, action: &str, detail: &str) {
    let result =
        sqlx::query("INSERT INTO audit (at, actor, action, detail) VALUES ($1, $2, $3, $4)")
            .bind(now())
            .bind(actor)
            .bind(action)
            .bind(detail)
            .execute(pool)
            .await;
    if let Err(e) = result {
        tracing::warn!(error = %e, "could not write audit entry");
    }
}

pub fn json_vec(raw: &str) -> Vec<String> {
    serde_json::from_str(raw).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::{WriterClock, begin_write};
    use crate::test_support::{logs as writer_logs, logs_at as writer_logs_at};
    use sqlx::postgres::PgPoolOptions;
    use std::time::Duration;
    use tracing::instrument::WithSubscriber;

    #[tokio::test]
    async fn read_snapshot_after_cancelled_begin() {
        use sqlx::Connection;
        use std::future::Future;
        use std::task::Poll;

        let dir = tempfile::tempdir().unwrap();
        let db = super::connect(dir.path()).await.unwrap();
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(db.connect_options().as_ref().clone())
            .await
            .unwrap();
        let mut conn = pool.acquire().await.unwrap();
        {
            // Cancel with BEGIN in flight, before the driver receives its acknowledgement.
            let mut begin = Box::pin(conn.begin());
            std::future::poll_fn(|cx| match begin.as_mut().poll(cx) {
                Poll::Pending => Poll::Ready(()),
                Poll::Ready(_) => panic!("BEGIN unexpectedly completed without yielding"),
            })
            .await;
        }
        sqlx::query("SELECT 1").execute(&mut *conn).await.unwrap();
        drop(conn);
        let mut tx = super::begin_read_snapshot(&pool).await.unwrap();
        let settings: (String, String) = sqlx::query_as(
            "SELECT current_setting('transaction_isolation'), current_setting('transaction_read_only')",
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(settings, ("repeatable read".into(), "on".into()));
        tx.rollback().await.unwrap();
        pool.close().await;
        db.close().await;
    }

    fn classify(pool_ms: u64, begin_ms: u64, body_ms: u64, commit_ms: u64) -> String {
        let ms = Duration::from_millis;
        let mut clock = WriterClock::start("test_threshold", 2);
        let started = clock.started;
        clock.pooled = Some(started + ms(pool_ms));
        clock.locked = Some(started + ms(pool_ms + begin_ms));
        clock.committing = Some(started + ms(pool_ms + begin_ms + body_ms));
        let end = started + ms(pool_ms + begin_ms + body_ms + commit_ms);
        let (logs, subscriber) = writer_logs_at(tracing::Level::DEBUG);
        tracing::dispatcher::with_default(&subscriber, || clock.report_at(end, true));
        drop(clock);
        String::from_utf8(logs.lock().unwrap().clone()).unwrap()
    }

    #[test]
    fn writer_clock_classifies_cumulative_hold_and_wait_thresholds() {
        let slow = classify(0, 0, 125, 125);
        assert!(
            slow.contains("WARN") && slow.contains("slow database write"),
            "{slow}"
        );
        assert!(
            slow.contains("body_ms=125") && slow.contains("commit_ms=125"),
            "{slow}"
        );

        let fast = classify(0, 0, 124, 125);
        assert!(!fast.contains("WARN"), "{fast}");
        assert!(
            fast.contains("DEBUG") && fast.contains("database write"),
            "{fast}"
        );

        let waited = classify(600, 400, 0, 0);
        assert!(
            waited.contains("WARN") && waited.contains("slow database write"),
            "{waited}"
        );
        assert!(waited.contains("pool_wait_ms=600") && waited.contains("begin_wait_ms=400"));

        let short_wait = classify(599, 400, 0, 0);
        assert!(!short_wait.contains("WARN"), "{short_wait}");
        for logs in [slow, fast, waited, short_wait] {
            assert_eq!(logs.lines().count(), 1, "{logs}");
        }
    }

    #[tokio::test]
    async fn writer_clock_attributes_pool_exhaustion_without_beginning() {
        let dir = tempfile::tempdir().unwrap();
        let db = super::connect(dir.path()).await.unwrap();
        let pool = PgPoolOptions::new()
            .max_connections(1)
            // The timeout also covers opening the first connection, which can be slow on a busy runner.
            .acquire_timeout(Duration::from_secs(1))
            .connect_with(db.connect_options().as_ref().clone())
            .await
            .unwrap();
        let held = pool.acquire().await.unwrap();
        let mut clock = WriterClock::start("test_pool_wait", 3);
        let (logs, subscriber) = writer_logs();
        assert!(matches!(
            clock.acquire(&pool).with_subscriber(subscriber).await,
            Err(sqlx::Error::PoolTimedOut)
        ));
        let [pool_wait, begin, body, commit] = clock.times(clock.finished.unwrap());
        assert_eq!(clock.stage, "pool");
        assert!(pool_wait >= Duration::from_millis(50));
        assert_eq!([begin, body, commit], [Duration::ZERO; 3]);
        let logs = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert_eq!(
            logs.matches("database write failed or abandoned").count(),
            1
        );
        assert!(logs.contains("stage=\"pool\""), "{logs}");
        drop(held);
        pool.close().await;
        db.close().await;
    }

    #[tokio::test]
    async fn writers_of_one_scope_wait_and_other_scopes_do_not() {
        let dir = tempfile::tempdir().unwrap();
        let db = super::connect(dir.path()).await.unwrap();
        let holder = begin_write(&db, "scope-a").await.unwrap();
        // A different scope is free immediately.
        let other = tokio::time::timeout(Duration::from_secs(2), begin_write(&db, "scope-b"))
            .await
            .expect("another scope must not wait")
            .unwrap();
        other.rollback().await.unwrap();
        // The same scope waits for the holder.
        let mut waiting = Box::pin(begin_write(&db, "scope-a"));
        assert!(
            tokio::time::timeout(Duration::from_millis(300), &mut waiting)
                .await
                .is_err()
        );
        holder.rollback().await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .expect("released scope")
            .unwrap()
            .rollback()
            .await
            .unwrap();
        db.close().await;
    }

    #[tokio::test]
    async fn writer_clock_reports_deferred_commit_failure_and_preserves_rollback() {
        let dir = tempfile::tempdir().unwrap();
        let db = super::connect(dir.path()).await.unwrap();
        sqlx::query("CREATE TABLE diagnostic_parent(id BIGINT PRIMARY KEY)")
            .execute(&db)
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE diagnostic_child(parent BIGINT REFERENCES diagnostic_parent(id)
             DEFERRABLE INITIALLY DEFERRED)",
        )
        .execute(&db)
        .await
        .unwrap();
        let mut clock = WriterClock::start("test_commit_failure", 1);
        let mut conn = clock.acquire(&db).await.unwrap();
        let mut tx = clock.begin(&mut conn, "test").await.unwrap();
        sqlx::query("INSERT INTO diagnostic_child VALUES(42)")
            .execute(&mut *tx)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let (logs, subscriber) = writer_logs();
        let error = clock
            .commit(tx)
            .with_subscriber(subscriber)
            .await
            .unwrap_err();
        assert!(matches!(error, sqlx::Error::Database(ref e) if e.is_foreign_key_violation()));
        let [_, _, body, commit] = clock.times(clock.finished.unwrap());
        assert_eq!(clock.stage, "commit");
        assert!(body >= Duration::from_millis(50));
        assert!(commit > Duration::ZERO);
        let logs = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert_eq!(
            logs.matches("database write failed or abandoned").count(),
            1
        );
        assert!(logs.contains("stage=\"commit\""), "{logs}");
        assert!(!logs.contains("diagnostic_child"), "{logs}");
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM diagnostic_child")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert_eq!(count, 0);
        drop(conn);
        db.close().await;
    }

    #[tokio::test]
    async fn writer_clock_reports_body_failure_without_logging_sql_or_input() {
        let dir = tempfile::tempdir().unwrap();
        let db = super::connect(dir.path()).await.unwrap();
        sqlx::query("CREATE TABLE diagnostic_body(input TEXT UNIQUE)")
            .execute(&db)
            .await
            .unwrap();
        let (logs, subscriber) = writer_logs();
        let result: sqlx::Result<()> = async {
            let mut clock = WriterClock::start("test_body_failure", 2);
            let mut conn = clock.acquire(&db).await?;
            let mut tx = clock.begin(&mut conn, "test").await?;
            for _ in 0..2 {
                sqlx::query("INSERT INTO diagnostic_body VALUES($1)")
                    .bind("synthetic-private-payload")
                    .execute(&mut *tx)
                    .await?;
            }
            clock.commit(tx).await
        }
        .with_subscriber(subscriber)
        .await;
        assert!(matches!(result, Err(sqlx::Error::Database(ref e)) if e.is_unique_violation()));
        let logs = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert_eq!(
            logs.matches("database write failed or abandoned").count(),
            1
        );
        assert!(logs.contains("stage=\"body\""), "{logs}");
        assert!(logs.contains("op=\"test_body_failure\""), "{logs}");
        assert!(logs.contains("items=2"), "{logs}");
        assert!(!logs.contains("diagnostic_body"), "{logs}");
        assert!(!logs.contains("synthetic-private-payload"), "{logs}");
        db.close().await;
    }

    #[tokio::test]
    async fn writer_clock_reports_cancelled_body_once_and_releases_scope() {
        let dir = tempfile::tempdir().unwrap();
        let db = super::connect(dir.path()).await.unwrap();
        sqlx::query("CREATE TABLE diagnostic_cancel(input TEXT)")
            .execute(&db)
            .await
            .unwrap();
        let (logs, subscriber) = writer_logs();
        let (ready, entered) = tokio::sync::oneshot::channel();
        let mut work = Box::pin(
            async {
                let mut clock = WriterClock::start("test_cancelled_body", 1);
                let mut conn = clock.acquire(&db).await.unwrap();
                let mut tx = clock.begin(&mut conn, "test-cancel").await.unwrap();
                sqlx::query("INSERT INTO diagnostic_cancel VALUES($1)")
                    .bind("synthetic-cancelled-payload")
                    .execute(&mut *tx)
                    .await
                    .unwrap();
                ready.send(()).unwrap();
                std::future::pending::<()>().await;
                clock.commit(tx).await.unwrap();
            }
            .with_subscriber(subscriber.clone()),
        );
        tokio::select! {
            result = entered => result.unwrap(),
            _ = &mut work => panic!("work must remain inside the transaction"),
        }
        tracing::dispatcher::with_default(&subscriber, || drop(work));
        let logs = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert_eq!(
            logs.matches("database write failed or abandoned").count(),
            1
        );
        assert!(logs.contains("stage=\"body\""), "{logs}");
        assert!(logs.contains("op=\"test_cancelled_body\""), "{logs}");
        assert!(!logs.contains("diagnostic_cancel"), "{logs}");
        assert!(!logs.contains("synthetic-cancelled-payload"), "{logs}");
        let tx = tokio::time::timeout(Duration::from_secs(5), begin_write(&db, "test-cancel"))
            .await
            .expect("the cancelled writer must release its scope")
            .unwrap();
        tx.rollback().await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM diagnostic_cancel")
            .fetch_one(&db)
            .await
            .unwrap();
        assert_eq!(count, 0);
        db.close().await;
    }

    /// Every static SQL statement in the server must prepare against the schema, so a dialect error
    /// in a query no test happens to run still fails the build instead of failing in production.
    #[tokio::test]
    async fn every_static_sql_literal_prepares_against_the_schema() {
        use sqlx::{Executor, SqlSafeStr};
        let dir = tempfile::tempdir().unwrap();
        let db = super::connect(dir.path()).await.unwrap();
        let mut conn = db.acquire().await.unwrap();
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut checked = 0;
        let mut failures = Vec::new();
        for entry in walkdir::WalkDir::new(&src)
            .into_iter()
            .filter_map(Result::ok)
        {
            let path = entry.path();
            let rel = path
                .strip_prefix(&src)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            if path.extension().is_none_or(|e| e != "rs") || rel.starts_with("immich/") {
                continue;
            }
            let text = std::fs::read_to_string(path).unwrap();
            for sql in string_literals(&text) {
                let head = sql.trim_start();
                let is_sql = [
                    "SELECT ",
                    "INSERT INTO ",
                    "UPDATE ",
                    "DELETE FROM ",
                    "WITH ",
                ]
                .iter()
                .any(|k| head.starts_with(k));
                if !is_sql || sql.contains('{') || sql.contains("{}") {
                    continue;
                }
                checked += 1;
                if let Err(error) = (&mut *conn)
                    .describe(sqlx::AssertSqlSafe(sql.clone()).into_sql_str())
                    .await
                {
                    // Fragments completed at run time, tables that tests create themselves, and
                    // parameters whose type sqlx supplies from the Rust bind.
                    let message = error.to_string();
                    if message.contains("at end of input")
                        || message.contains("relation \"")
                        || message.contains("could not determine data type")
                        || rel == "db.rs"
                        || rel == "legacy_import.rs"
                    {
                        continue;
                    }
                    failures.push(format!("{rel}: {error}\n  {}", sql.replace('\n', " ")));
                }
            }
        }
        assert!(
            checked > 300,
            "only {checked} statements found; the scanner is broken"
        );
        assert!(
            failures.is_empty(),
            "{} of {checked} statements do not prepare:\n{}",
            failures.len(),
            failures.join("\n")
        );
        drop(conn);
        db.close().await;
    }

    /// Plain and raw string literals of a Rust source file (comments are skipped line-wise).
    fn string_literals(text: &str) -> Vec<String> {
        let b: Vec<char> = text.chars().collect();
        let (mut i, mut out) = (0, Vec::new());
        while i < b.len() {
            if b[i] == '/' && b.get(i + 1) == Some(&'/') {
                while i < b.len() && b[i] != '\n' {
                    i += 1;
                }
            } else if b[i] == '\'' {
                // char literal or lifetime: skip `'x'` / `'\x'` forms only
                if b.get(i + 2) == Some(&'\'') {
                    i += 3;
                } else if b.get(i + 1) == Some(&'\\') {
                    i += 2;
                    while i < b.len() && b[i] != '\'' {
                        i += 1;
                    }
                    i += 1;
                } else {
                    i += 1;
                }
            } else if b[i] == 'r'
                && matches!(b.get(i + 1), Some('"') | Some('#'))
                && (i == 0 || !(b[i - 1].is_alphanumeric() || b[i - 1] == '_'))
            {
                let mut j = i + 1;
                let mut hashes = 0;
                while b.get(j) == Some(&'#') {
                    hashes += 1;
                    j += 1;
                }
                if b.get(j) != Some(&'"') {
                    i += 1;
                    continue;
                }
                j += 1;
                let start = j;
                let close: String = std::iter::once('"')
                    .chain(std::iter::repeat_n('#', hashes))
                    .collect();
                let close: Vec<char> = close.chars().collect();
                while j + close.len() <= b.len() && b[j..j + close.len()] != close[..] {
                    j += 1;
                }
                out.push(b[start..j.min(b.len())].iter().collect());
                i = j + close.len();
            } else if b[i] == '"' {
                let mut j = i + 1;
                let mut s = String::new();
                while j < b.len() && b[j] != '"' {
                    if b[j] == '\\' {
                        j += 1;
                        match b.get(j) {
                            Some('n') => s.push('\n'),
                            Some('\n') => {
                                while b.get(j + 1).is_some_and(|c| c.is_whitespace()) {
                                    j += 1;
                                }
                            }
                            Some(c) => s.push(*c),
                            None => {}
                        }
                    } else {
                        s.push(b[j]);
                    }
                    j += 1;
                }
                out.push(s);
                i = j + 1;
            } else {
                i += 1;
            }
        }
        out
    }
}
