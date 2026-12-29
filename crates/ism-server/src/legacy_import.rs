//! One-time import of the previous SQLite database's configuration into PostgreSQL.
//!
//! Only configuration moves over: servers, accounts, libraries, folder mappings, shares, peers,
//! tokens, admin users and settings. Operations, recoveries, conflicts, queues and every other
//! piece of in-flight state start empty, so nothing stuck in the old database survives. Files
//! that already match on both sides are found again by the normal scans; anything that does not
//! match becomes a decision for that file alone.

use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{PgPool, Row};

const MARKER: &str = "legacy_sqlite_import";

/// Columns that describe progress through the old instance's event stream. They restart at zero
/// because the event log itself starts empty.
const RESET: &[(&str, &str)] = &[
    ("peers", "cursor"),
    ("peers", "events_applied"),
    ("peers", "received_cursor"),
    ("shares", "event_start_seq"),
];

/// Parents before children.
const TABLES: &[&str] = &[
    "admin_users",
    "sessions",
    "immich_servers",
    "immich_accounts",
    "immich_libraries",
    "mappings",
    "client_tokens",
    "peers",
    "peer_invites",
    "shares",
    "watch_settings",
    "settings",
];

pub(crate) fn legacy_path(data_dir: &Path) -> Option<PathBuf> {
    if std::env::var("ISM_LEGACY_IMPORT").is_ok_and(|v| v == "off") {
        return None;
    }
    let path = data_dir.join("ism.sqlite");
    path.is_file().then_some(path)
}

pub(crate) async fn run_if_needed(pool: &PgPool, data_dir: &Path) -> anyhow::Result<()> {
    let Some(path) = legacy_path(data_dir) else {
        return Ok(());
    };
    let done: Option<String> = sqlx::query_scalar("SELECT value FROM settings WHERE key = $1")
        .bind(MARKER)
        .fetch_optional(pool)
        .await?;
    if done.is_some() {
        return Ok(());
    }
    let counts = import(pool, &path).await?;
    tracing::info!(
        path = %path.display(),
        rows = counts.iter().map(|(_, n)| n).sum::<u64>(),
        "imported the previous SQLite configuration; operations, recoveries and conflicts start fresh"
    );
    Ok(())
}

pub(crate) async fn import(pool: &PgPool, path: &Path) -> anyhow::Result<Vec<(&'static str, u64)>> {
    let source = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(SqliteConnectOptions::new().filename(path).read_only(true))
        .await
        .with_context(|| format!("cannot open {}", path.display()))?;
    let mut tx = pool.begin().await?;
    let mut counts = Vec::new();
    for table in TABLES {
        let source_columns: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT name FROM pragma_table_info('{table}')"
        )))
        .fetch_all(&source)
        .await?;
        if source_columns.is_empty() {
            counts.push((*table, 0));
            continue;
        }
        let target: Vec<(String, String)> = sqlx::query_as(
            "SELECT column_name::text, data_type::text FROM information_schema.columns
             WHERE table_schema = current_schema() AND table_name = $1
             ORDER BY ordinal_position",
        )
        .bind(table)
        .fetch_all(&mut *tx)
        .await?;
        if target.is_empty() {
            bail!("table {table} is missing from the new schema");
        }
        let columns: Vec<&(String, String)> = target
            .iter()
            .filter(|(name, _)| source_columns.iter().any(|c| c == name))
            .collect();
        let select = columns
            .iter()
            .map(|(name, _)| format!("CAST(\"{name}\" AS TEXT)"))
            .collect::<Vec<_>>()
            .join(", ");
        let names = columns
            .iter()
            .map(|(name, _)| format!("\"{name}\""))
            .collect::<Vec<_>>()
            .join(", ");
        let values = columns
            .iter()
            .enumerate()
            .map(|(i, (_, kind))| {
                let n = i + 1;
                match kind.as_str() {
                    "bigint" | "integer" | "smallint" => format!("(${n}::text)::bigint"),
                    "boolean" => format!("(${n}::text)::boolean"),
                    _ => format!("${n}::text"),
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        let insert =
            format!("INSERT INTO \"{table}\" ({names}) VALUES ({values}) ON CONFLICT DO NOTHING");
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {select} FROM \"{table}\""
        )))
        .fetch_all(&source)
        .await
        .with_context(|| format!("cannot read {table}"))?;
        let mut copied = 0;
        for row in &rows {
            let mut query = sqlx::query(sqlx::AssertSqlSafe(insert.clone()));
            for (i, (name, _)) in columns.iter().enumerate() {
                let value: Option<String> = row.try_get(i)?;
                let value = if *table == "immich_servers" && name == "compatible" {
                    Some("false".to_owned())
                } else if *table == "immich_servers" && name == "external_library_api_capable" {
                    None
                } else if *table == "immich_servers" && name == "compatibility_detail" {
                    Some("API-only upgrade: run the Immich API compatibility check".to_owned())
                } else if RESET.contains(&(*table, name.as_str())) {
                    Some("0".to_owned())
                } else {
                    value
                };
                query = query.bind(value);
            }
            copied += query.execute(&mut *tx).await?.rows_affected();
        }
        counts.push((*table, copied));
    }
    sqlx::query(
        "SELECT setval(pg_get_serial_sequence('admin_users', 'id'),
                       GREATEST((SELECT COALESCE(MAX(id), 1) FROM admin_users), 1))",
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query("INSERT INTO settings (key, value) VALUES ($1, $2) ON CONFLICT DO NOTHING")
        .bind(MARKER)
        .bind(path.display().to_string())
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    source.close().await;
    Ok(counts)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn legacy(dir: &Path) -> PathBuf {
        let path = dir.join("ism.sqlite");
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(true),
            )
            .await
            .unwrap();
        for statement in [
            "CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
            "INSERT INTO settings VALUES ('instance_id', 'instance-1')",
            "CREATE TABLE immich_servers (id TEXT PRIMARY KEY, name TEXT NOT NULL, url TEXT NOT NULL,
               compatible INTEGER NOT NULL, external_library_api_capable INTEGER,
               compatibility_detail TEXT, created_at TEXT NOT NULL, database_url_enc TEXT,
               maintenance_json TEXT NOT NULL)",
            "INSERT INTO immich_servers VALUES ('server-1','Synthetic server','https://immich.example',
               1,1,'Old schema check passed','2026-01-01T00:00:00Z','retired-encrypted-setting','{}')",
            "CREATE TABLE peers (id TEXT PRIMARY KEY, name TEXT NOT NULL, url TEXT NOT NULL,
               instance_id TEXT, secret_enc TEXT NOT NULL, status TEXT NOT NULL, last_seen_at TEXT,
               last_error TEXT, cursor INTEGER NOT NULL DEFAULT 0,
               events_applied INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL,
               received_cursor INTEGER NOT NULL DEFAULT 0, retired_column TEXT)",
            "INSERT INTO peers VALUES ('p1', 'Peer', 'https://peer.example', 'instance-2', 'enc',
               'online', NULL, NULL, 41, 7, '2026-01-01T00:00:00Z', 9, 'ignored')",
            "CREATE TABLE shares (id TEXT PRIMARY KEY, name TEXT NOT NULL, root_id TEXT NOT NULL,
               path TEXT NOT NULL, peer_ids_json TEXT NOT NULL, enabled INTEGER NOT NULL,
               last_scan_at TEXT, event_start_seq INTEGER NOT NULL DEFAULT 0)",
            "INSERT INTO shares VALUES ('s1', 'Photos', 'root-1', '', '[\"p1\"]', 1, NULL, 12)",
            "CREATE TABLE operations (id TEXT PRIMARY KEY)",
            "INSERT INTO operations VALUES ('stuck-operation')",
        ] {
            sqlx::query(sqlx::AssertSqlSafe(statement))
                .execute(&pool)
                .await
                .unwrap();
        }
        pool.close().await;
        path
    }

    #[tokio::test]
    async fn imports_configuration_only_and_restarts_progress() {
        let dir = tempfile::tempdir().unwrap();
        let path = legacy(dir.path()).await;
        let target = crate::db::connect(dir.path()).await.unwrap();
        run_if_needed(&target, dir.path()).await.unwrap();
        assert!(path.is_file());

        let instance: String =
            sqlx::query_scalar("SELECT value FROM settings WHERE key = 'instance_id'")
                .fetch_one(&target)
                .await
                .unwrap();
        assert_eq!(instance, "instance-1");
        let compatibility: (bool, Option<bool>) = sqlx::query_as(
            "SELECT compatible,external_library_api_capable FROM immich_servers WHERE id='server-1'",
        ).fetch_one(&target).await.unwrap();
        assert_eq!(
            compatibility,
            (false, None),
            "legacy schema checks cannot authorize API-only operations"
        );
        let peer: (i64, i64, i64, bool) = sqlx::query_as(
            "SELECT cursor, events_applied, received_cursor, instance_id = 'instance-2'
             FROM peers WHERE id = 'p1'",
        )
        .fetch_one(&target)
        .await
        .unwrap();
        assert_eq!(peer, (0, 0, 0, true));
        let share: (bool, i64) =
            sqlx::query_as("SELECT enabled, event_start_seq FROM shares WHERE id = 's1'")
                .fetch_one(&target)
                .await
                .unwrap();
        assert_eq!(share, (true, 0));
        let operations: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM operations")
            .fetch_one(&target)
            .await
            .unwrap();
        assert_eq!(operations, 0);

        sqlx::query("DELETE FROM peers")
            .execute(&target)
            .await
            .unwrap();
        run_if_needed(&target, dir.path()).await.unwrap();
        let again: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM peers")
            .fetch_one(&target)
            .await
            .unwrap();
        assert_eq!(again, 0, "the import runs only once");
    }
}
