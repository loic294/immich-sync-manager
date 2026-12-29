# Known limitations

- **Requires the Immich fork's file APIs.** Compatibility follows API capabilities, not a pinned
  version or database schema. Missing APIs block the affected operation; there is no SQL fallback.
- **Immich write safety rests on the barrier.** Immich-linked writes run only while Immich's watcher
  and scheduled scans are off. Operations needing queue quiescence pause the `library` queue;
  guarded file API operations can run without waiting for it. Concurrent changes that invalidate
  an API snapshot stop the operation and require retry or recovery.
- **Change detection is ISM's.** Immich's file watcher and scheduled scans stay off; changes made
  outside ISM reach Immich through ISM's watcher, with a library scan 2 minutes after the last change.
  Polled network shares notice changes only at the next pass (default every 5 minutes). Mappings
  that are not linked to an Immich library or a peer share are not watched.
- **Ownership transfers** require explicit approval and are validated by Immich's file-move API.
  ISM does not inspect Immich's internal tables to predict transfer blockers.
- **Trash.** ISM's trash keeps files in `.ism-trash` in each root and the assets in Immich's trash. If
  Immich empties its trash first, restoring brings the files back as new assets (with new IDs).
  File-group restores check the names, types and SHA-256 hashes of quarantined originals and
  companions, and refuse an incomplete or changed group. Folder restores check a recursive inventory,
  including empty directories; folders containing symlinks or special files cannot be trashed.
  Older file-group and folder trash entries without inventories cannot be restored automatically.
  Inventory checks do not exclude concurrent external writers.
- **Peer sync backfills by inventory, not history.** A share that is added or re-enabled compares
  each peer's current inventory of it, not the events it missed. Intermediate renames are seen as a
  deletion plus a new file, so on an Immich-linked root such a file is imported again with a new
  asset ID. Paths with an open conflict are skipped until the conflict is resolved.
- **Sync conflicts require a version decision.** Skipping is refused before recovery is exhausted.
  File and folder decisions can preserve both versions. An overlapping folder decision covers the
  common ancestor, so keeping both preserves the receiving tree as a conflict copy.
- **Cross-filesystem moves copy before removing the source.** Files, companions and whole folders
  are staged on the destination filesystem, verified with SHA-256, and published without replacing
  existing entries. Modification times and permissions are preserved and verified; ownership,
  ACLs and extended attributes are not copied. Symlinks and special files are refused. These moves
  need enough free destination space for the entire copy and take longer than same-filesystem
  renames. A failure after publication or an interruption enters recovery (see
  [recovery.md](recovery.md)); the destination copy is retained if source removal fails. Recovery
  needs a complete trusted source or destination and retains matching partial copies in ISM trash.
  Unknown entries, divergent bytes, or insufficient legacy journals remain unverified.
- **External writers are not excluded.** Path checks reject existing symlinks, but they do not
  prevent another process from swapping a path after it has been checked. Coordinate access to
  managed roots; these checks are not an exclusive filesystem barrier.
- **One server per data directory.** Upload locking is process-local. Do not run multiple ISM
  processes against the same data directory or concurrently write the same managed root; use
  separate roots for peer instances.
- **Clock skew** over 5 minutes between peers rejects peer requests.
