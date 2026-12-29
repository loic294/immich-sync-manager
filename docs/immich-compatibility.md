# Immich compatibility

ISM accesses Immich **exclusively through HTTP APIs**. It has no Immich database connection,
SQL adapter, schema inspection or database fallback. ISM's own PostgreSQL state database is separate
and remains required.

Use the [Immich fork](https://github.com/loic294/immich) with external-library file management enabled.
Compatibility is capability-based: the server version is displayed for information, not compared
against a fixed version or migration name. Missing routes, permissions and stale identities fail
explicitly rather than falling back to SQL.

## Required file APIs

All paths below are relative to `/api`. These routes require an administrator API key with
`library.update` and file management enabled in Immich.

| Route | Purpose |
| --- | --- |
| `POST /libraries/:id/files/add` | Import an original after ISM publishes it. |
| `POST /libraries/:id/files/remove` | Reconcile an outside original-file removal. |
| `POST /libraries/:id/files/move` | Update original path, library and ownership while preserving asset identity. |
| `POST /libraries/:id/files/references` | Enumerate original and sidecar references for an exact path or subtree, including other owners and trashed assets. |
| `POST /libraries/:id/files/sidecars/move` | Move a sidecar association with expected asset identity and source-path guards. |
| `POST /libraries/:id/files/sidecars/remove` | Remove an association after quarantine, without deleting the original asset or filesystem content. |

Reference enumeration follows every opaque cursor. A failed, stale, malformed or non-advancing page
is an error, never proof of absence. Recovery checks both disk content and API references; a live or
foreign reference prevents completion.

Original moves request `preserveSidecars: true`. Planned sidecar changes follow the original move,
using the expected destination asset snapshot. Cross-library sidecar moves specify the original
`sourceLibraryId` while the route identifies the destination library. Missing legacy identity
evidence requires review rather than a database lookup.

Other operations use Immich's normal APIs for accounts, libraries, asset details, thumbnails,
trash/restore, configuration and queues. Asset-owner credentials remain necessary for owner-scoped
operations. External-library changes use administrator credentials and retry a forbidden key with
the other connected healthy administrators.

## Maintenance and recovery

ISM keeps Immich's file watcher and periodic library scans off. It rechecks these settings before
managed changes and reports settings drift instead of silently overriding it. Operations requiring
queue quiescence pause Immich's `library` queue and confirm that no job is running. Native file
synchronization APIs do not need an unscoped scan fallback.

Filesystem changes retain revision/content checks, ISM trash and explicit purge. API failures are
compensated where possible. If sidecar changes may have partially applied, ISM retains the files and
original asset in their current verified state and enters recovery; it does not pretend the API
batch was a single database transaction.

## Upgrade

Upgrade the Immich fork before ISM. ISM's state migration deletes obsolete stored Immich database
credentials and move-mode settings and invalidates schema-based compatibility results. Run
**Servers -> Check** to verify API access. Existing interrupted-operation journals remain readable;
insufficient legacy sidecar evidence blocks automatic recovery.

The old stock-v3.4.1 SQL proof is historical only. Its executable SQL harness has been removed;
its archived results do not establish compatibility of this API-only implementation.
