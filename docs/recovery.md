# Verification and recovery

Sync no longer has a separate recovery queue. One durable `sync_work` record follows each
desired revision through queuing, downloading, staging, publishing, verifying and completion.
Retrying never turns an unverified mutation into a successful outcome.

**Active & queued** shows unfinished work; **Sync issues** shows waits and decisions;
**Completed syncs** contains verified outcomes. A download reaching 100% is not completion:
managed publication and the resulting filesystem and Immich effects must still be verified.

## Automatic recovery

Network errors, unavailable sources, mounts and Immich servers, transfer hours and other
temporary conditions schedule another attempt for that item. Independent eligible work can
continue. Restart releases interrupted claims and resumes staging by its actual byte offset.
Checksum-mismatched staging is retained separately and is never published.

A publication retains its managed operation ID. The generic operation journal records the
filesystem and guarded Immich steps. Only an operation proven untouched may be requeued without
recovery; interrupted mutations require postcondition verification. An uncertain mutation keeps
its maintenance barrier. There is no chain of replacement transfer and recovery jobs.

Existing ISM trash remains available. No recovery path purges files automatically or uses SQL
against Immich.

## Decisions and changed plans

Concurrent ordinary files normally need no decision: both byte versions are preserved before
canonical replacement. A deletion concurrent with an edit, conflicting file/directory layouts,
or an occupied preservation path can still require intervention.

Choices bind the compared destination version. ISM rechecks the actual content, causal version,
root mapping and share membership before executing. A changed plan is not permission to
overwrite the newer file. Separate incompatible folder layouts with managed moves and let the
next comparison replan them. Explicitly cancelled or unverifiable operations are not silently
discarded.

Root failures and incomplete inventory scans remain visible until a successful scan. A missing
mount is never interpreted as a mass deletion. Correct the mount, permissions or mapping rather
than granting world-writable access or bypassing the barrier.

## Cutover from the former engine

The one-time fresh-start migration permanently deletes all previous operations and upload
records, the former sync archive, queues, conflicts, inventories and scan bookkeeping. Old
requests are not replayed, verified or marked successful, and cannot block the new engine.
Current files are the source of the new baseline. Trash, staging files and configuration survive.
Both instances must run the replacement protocol.

The migration runs before workers start, with the previous process stopped. It clears the
deleted operations' maintenance holders and recovery counts while preserving queue-pause
ownership for normal resumption and retaining settings-drift checks. This reset runs only once.
New operations retain normal restart recovery and verification.

## Generic operation safety

Non-sync managed operations retain their journals, cross-filesystem copy-before-remove checks,
trash inventories, rollback and verified recovery. Durable folder-review manifests remain
generic operation machinery, not a legacy sync subsystem. They reject symlinks, special files
and observed concurrent changes; an incomplete or expired review never authorizes mutation.

Background activity records are diagnostic reporting, not mutation grants or recovery journals.
Reporting errors must not be hidden, but a buffered progress update is not evidence that a
library operation failed. Coordinate external writers: the Immich barrier does not freeze
arbitrary processes writing to the same filesystem.
