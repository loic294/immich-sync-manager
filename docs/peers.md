# Peer synchronization

ISM compares the observed inventories of named shared folders. It does not replay a peer event
log or hand work between independent transfer and recovery queues. Each desired revision has
one durable work identity, its expected destination, captured root mapping, dependencies,
staging offset, managed operation and verified outcome.

## Deployment and fresh baseline

Upgrade both instances together. The signed peer protocol is `/api/peer/v2`; there is no
compatibility worker or fallback to the old protocol.

The one-time reset permanently deletes all previous operation history, upload records, sync
archives, queues, conflicts, inventories and scan bookkeeping. There is no retained legacy
archive, verification pass or old-task startup gate. Pairings, share definitions, settings,
accounts, mappings, library files, ISM trash and staging files remain in place.

Deploy with the previous ISM process stopped. The reset runs transactionally during migration,
before any workers start. Old maintenance holders and recovery obligations are cleared; ownership
of an ISM-paused Immich queue is retained so the normal controller can resume it. Settings-drift
checks remain enforced. Later restarts do not repeat the reset or discard new work.

Each instance builds a new inventory from the files actually present. The baseline unions
both sides: missing files are copied, identical content merges causal versions, and absence
alone is never interpreted as an old deletion.

## Pairing and shares

1. On instance A, use **Peers -> Create invite**.
2. On instance B, accept the invite using A's private URL and B's callback URL.
3. Configure the same share name on both instances, selecting the appropriate local folder and
   paired peers. Paths may differ between machines.

Every request is signed. Clock skew over five minutes rejects requests; keep time synchronized.
Do not expose peer endpoints to an untrusted public network.

The local and last observed peer file counts describe inventories, not a filesystem scan run by
the UI. Equal counts do not prove equal contents.

## Sync activity and progress

The Sync page combines local incoming work with outgoing work reported by each receiver over
the signed v2 API. Active, queued and completed work share one paginated view, with running work
first. Receiver failures are shown explicitly; incomplete totals never claim overall completion.
The browser receives live snapshots over its WebSocket, including changes when only the remote
receiver is making progress.

Progress includes both directions. Transfer speed measures actual received network bytes over
the last minute (or time since transfers began if shorter), not resumed staging bytes or local
preservation copies. Remaining time is estimated from outstanding network bytes and measured
speed; it is unavailable when receivers cannot be checked or no transfer is running.
During initial inventory discovery, counts describe discovered work, not the whole library:
there is no overall percentage or ETA. After discovery, the main progress bar counts completed
publications, not downloaded bytes. Each active row shows its current publication step and last
update. Detailed inventory progress appears in **Operations -> Background activity**.

Thumbnails can come from the peer before publication and from the local destination afterward.
Transfer details show current source files and related sidecars. These previews describe the
current source, not a revision-pinned conflict comparison; source paths are retained for renamed
and preservation copies. Peer thumbnails respect transfer hours and enabled share membership.

## Convergence and safety

Independent peer comparisons use revision-pinned pages of at most 500 entries. A continuing
comparison finishes its original inventory even while new changes arrive; subsequent passes
pick up those changes. Cursors survive restart. Expired snapshots explicitly restart the pass.
Superseded inventory history is retained for at least 24 hours and until active readers release
it. Tombstones retain causal deletion evidence.

The scanner streams bounded batches and publishes only stable observations. A complete,
successful enumeration, a still-mounted root, unchanged mapping and a direct absence recheck
are required before a tracked file becomes a deletion. Read failures and missing `.ism-root`
markers are errors, never empty folders.

Managed moves, renames, file trash, directory changes and writes update observed causal state.
Management changes do not wait for transfer hours. Verified file-move lineage can use a managed
rename instead of downloading and importing the same file again. Directory removal proceeds
only after its individually verified children are gone; unexpected contents are not deleted.

Library mutations always pass through `ops/` and the Immich maintenance barrier. Deletes and
replacements go to ISM trash; purge remains an explicit action. Immich access is HTTP-only.
Changes to root mappings, membership or file policy invalidate unexecuted plans.
Remapping a share starts a fresh causal epoch: old deletion evidence cannot authorize deleting
files in the new location. Changing file policy retains causal history instead of resetting it.

## Concurrent versions

When two instances independently change an ordinary file, ISM preserves both automatically.
A deterministic checksum ordering chooses the canonical filename, not which data survives.
The other version is stored as `name (conflict FULL_SHA256).ext` on both instances. Canonical
replacement depends on verified publication of the preservation copy first.

Different bytes at that preservation path, incompatible file/directory layouts, and deletion
concurrent with an independent edit require a decision. A filename budget too small for the
preservation suffix fails explicitly. Nothing is silently overwritten. Resolve incompatible
folder layouts by moving one tree to a separate path with managed operations; the next
comparison incorporates that change.

## Scheduling and restart

Copies use resumable 16 MiB byte ranges. Sources check announced size and modification time
before serving; small files are rehashed. The receiver verifies the complete SHA-256 before
publication. Unverified staging is retained separately, never counted as delivered.
Sidecars and configured companions can be transferred independently.

File-content transfers respect **Hours & overrides**. An invalid schedule fails closed unless
an applicable explicit override permits the transfer. `ISM_PEER_TRANSFER_CONCURRENCY` bounds
simultaneous work (default 3, range 1-32). Stalled files have their own retry times; they do not
become a queue-head prerequisite for unrelated paths. Awaiting a managed operation does not
hold a download slot.

Downloads, publication verification, and local metadata/adoption work have separately bounded
lanes. Downloads use that limit; verification is capped at four and local work at two.
Background inventory checksums have a separate two-read budget. Comparisons load stable share evidence once per bounded
batch, then revalidate at mutation admission. Completed-publication verification holds its durable
file footprint, never the global gate during hashing or Immich HTTP calls. Revision-bound checksum
evidence is reused between verification and the short inventory commit; changed evidence is
rehashed or rejected, never trusted silently.

Publication keeps the same work row and links its upload and operation atomically. Restart
reclaims work and resumes verified staging. Interrupted operations must pass generic journal,
filesystem and Immich verification; an error or cancellation is never reported as convergence.
Transient failures retry automatically without a permanent attempt limit. See
[recovery](recovery.md) for what still requires intervention.

Synology `@eaDir`, ISM's reserved paths and configured junk names/prefixes are excluded at every
path depth. Exclusion is not permission to delete previously stored files.
