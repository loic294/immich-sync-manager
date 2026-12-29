# File watching

Immich's own file watcher and scheduled library scans stay **off**; ISM detects file changes in the
mapped folders and synchronizes them with Immich. Every mapping linked to an Immich library or a peer
share is watched.

## Modes

**Operations -> Background activity** shows root and share scans while they run, including file
enumeration, checksum verification, and reconciliation progress. It also shows paused detection,
file-settling delays, and library batches waiting for maintenance or Immich queue completion.
An unknown scan total stays unknown until enumeration provides one.

Each shared-inventory run reports entries visited, files verified, bytes actually hashed,
the current path, and the last progress time. Long hashes update progress during the read;
waiting to commit inventory is shown separately. Failed and interrupted runs remain recorded.
Per-file hash checkpoints are committed with inventory batches. Restart repeats enumeration,
but reuses unexpired verification only when the root binding, checksum and local file identity
(including change time on Unix) still match. Periodic verification still rehashes expired evidence.
Watcher events and manual Sync requests wake shared inventories; the independent full-inventory
safety pass uses the verification interval rather than polling every share again every five minutes.

After the initial Background activity snapshot, a new task must keep the same sync status for
**15 seconds** before its row appears. A row is removed only after the task has remained absent for
15 seconds; reappearing cancels removal. Status, progress and details of visible tasks update
immediately. Progress updates do not restart an addition's timer, but a status change does.
This only stabilizes the current Background activity table, not managed operations or recent-run
history, and does not delay the work itself.

Folder availability reporting retains the last verified marker result for up to 30 seconds if a
new check is slow or all check workers are busy. Concurrent requests share an in-flight check;
finishing after the reporting deadline still updates its result. A missing or invalid marker must
remain unavailable for **15 seconds** before the UI reports the folder as disconnected.
A successful check resets this confirmation period immediately. During confirmation ISM shows a
quiet connection check rather than a disconnection warning. Without a recent result, availability
remains explicitly unknown.
This reporting cache never authorizes file operations, which still verify the folder directly.

Set per mapping on the Mappings page (eye button):

The main folder has its own mode and polling interval. Add explicit root-relative **Subfolder
overrides** to use different polling intervals or **Watch** mode. Unconfigured descendants inherit
their nearest configured ancestor. The most specific rule owns each path: a main-folder pass does
not scan overridden subfolders early. Watch mode uses native events with a daily safety pass and
falls back to polling with a warning if native events are unavailable.

Every mapping has a **Sync** button. It durably queues a full mapping detection pass and prioritized
scoped Immich synchronization, and wakes its peer shares for reconciliation. Active work is not
interrupted and pending work is preserved. Later automatic changes cannot postpone the manual
library batch. Maintenance barriers, mount verification, paused-detection safeguards, and allowed
peer transfer hours still apply. A paused or failed detection request remains queued for retry.

| Mode | Behavior |
| --- | --- |
| **Auto** (default) | Polling on network and VM-shared filesystems (SMB/CIFS, NFS, 9p, virtiofs as used by Docker Desktop, …, detected from the filesystem type), native events otherwise. |
| **Native** | Operating-system change events. Falls back to polling, with a warning, when events overflow or the watch limit is reached. |
| **Poll** | ISM compares the folder with a saved snapshot (path, size, modification time, inode) every poll interval (default 5 minutes, 1 minute to 24 hours). |

A full polling pass runs after every restart, so changes made while ISM was stopped are found.
Passes are throttled. ISM's staging and trash folders, partial or temporary files, the Immich
library's exclusion patterns and the **Ignored names** and **Ignored prefixes** from
**Settings → Files and sidecars** are ignored.

**Ignored names** accepts case-insensitive glob patterns matching a whole file or folder name
at any depth. For example, `*.tmp` ignores names ending in `.tmp` (including `.TMP`), `draft-?.jpg`
matches a single character after `draft-`, and `[ab]*.bak` matches backup names starting with `a`
or `b`. Plain names such as `Thumbs.db` still match exactly. Patterns cannot contain `/`; an
ignored folder also excludes its descendants. Use `[*]`, `[?]`, or `[[]` to match a literal
wildcard or opening bracket. Invalid patterns are rejected when saving.
**Ignored prefixes** remains a literal starts-with match, not a glob.

If the folder is unreachable, or a snapshot that held files is suddenly empty, detection **pauses**
for that mapping with a warning; nothing is treated as deleted. After checking the mount, click
**Accept contents** to take the current contents as the new baseline.

## ISM's own changes

Before ISM moves, renames, trashes, restores, uploads or copies a file from a peer, it records the
expected result (path, and size and modification time when known) for a limited time. Matching
changes are ignored by the watcher; anything else is treated as an outside change. Uploads, peer
copies and restores use the existing file APIs first. Work not already handled by an operation's
API updates enters the scoped synchronization queue. Successful direct synchronization
does not schedule another scan.

## Scoped synchronization and scan fallback

Each detected outside change (or ISM request) in a library's import path sets its synchronization
to run **2 minutes** later (`ISM_SCAN_DELAY_SECS`); every further change restarts the timer. A due
batch waits while a managed operation holds or prepares the server's write barrier. Exact paths,
change kinds and requests arriving during a running batch are saved in the database and survive restarts.

Outside additions and removals first use the fork's `/libraries/:id/files/add` and `files/remove`
APIs. Successfully handled files cause **no scan**. Modified files have no direct update endpoint,
and the add endpoint does not update existing assets, so they request the affected parent folder.
Unsupported companion additions also fall back to
that folder. Directory imports use the directory itself. Overlapping folder scopes are coalesced;
other folders and other library import paths are not included.

Every fallback uses `POST /libraries/:id/scan` with a nonempty `path` in **Immich's path namespace**,
not the ISM container path. ISM requires the fork's external-library capability (probing when
unverified); stock Immich must not receive a scope it might ignore. There is **no automatic
full-library fallback**, including when the scoped endpoint rejects an inaccessible/deleted folder.
Explicit full scans requested manually in Immich are unchanged.

Authentication errors, known-library errors and failures of an API previously confirmed available
remain errors, following the existing capability rules. Failed work is retained and its error
appears in the Overview queue; a later request retries it. If Immich rejects a removal because the
file exists, ISM checks the mapped root and, only when it can verify a regular file, uses the file
add API to synchronize the reappeared file. It checks again before completing the batch. If the
file is rejected as unsupported, ISM logs its path and requests a scoped parent-folder scan before
checking it again. If the file or mapping cannot be verified, the work remains queued. On startup,
previously retained work with either the stale-removal or unsupported-file rejection is retried
once. The fork's folder scan discovers new files but does not reconcile existing-asset metadata or
removals. Other failed removals remain errors rather than pretending a folder scan repaired them.
Refreshing existing metadata remains an Immich API limitation; ISM does not work around it with a
full scan.

After a successful batch, including one handled entirely by file APIs, ISM emits the existing
`library_scanned` event and looks up imported upload asset IDs. For queued folder scans it first
waits for the library queue to become idle. The Overview page shows the queue with countdowns.

On upgrade, legacy pending scans have no recoverable folder scope. They are stopped with an
explicit queue error instead of being replayed as full-library scans; request scoped synchronization
again for any work that was pending.

## Peers

Changes under a peer share's folder schedule a rescan of that share once the files have settled, so
peers learn about local additions without waiting for the periodic full rescan.
