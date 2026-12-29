# Immich Sync Manager: rules for coding agents

Rust workspace (`crates/ism-core`: pure logic and DTOs; `crates/ism-server`: Axum server, PostgreSQL state database,
Immich API access, workers) plus the web UI in `web/` (its own rules: `web/AGENTS.md`).

## Commands
- `make check`: rustfmt, clippy (`-D warnings`), all Rust tests, then the web gate. Must be green.
- `make fmt`, `make dev-server` (data in `.data/`), `make dev-web`, `make image`, `make clean`.
- `make gen-api` after changing any DTO in `ism-core::dto`; commit the regenerated
  `web/src/api/generated/*.ts`.
- Keep Rust build artifacts small: dev/test profiles disable debug symbols and incremental
  compilation. Do not override these settings for routine validation; opt in to line tables only
  when debugging requires them, then remove generated targets when the work is finished.

## Invariants
- Access Immich exclusively through its HTTP APIs, including planning and recovery. Keep SQL
  limited to ISM's own state database; compatibility depends on API capabilities, not Immich schemas.
- For a missing Immich capability, extend the fork's API instead of adding database access.
- Every library file change goes through a managed operation (`ops/`) inside the maintenance
  barrier (`maintenance.rs`). Fail closed: if something cannot be verified, stop and report.
- Deletes go to the ISM trash; purge is always an explicit action.
- Peer file-content transfers respect allowed hours; management events do not wait.

## Privacy
Fixtures, docs and tests use synthetic names, `*.example` hosts and documentation IP ranges only.
Never commit real paths, hostnames, accounts or credentials.
