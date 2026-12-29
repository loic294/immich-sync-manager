CREATE TABLE sync_cutover (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    ready BOOLEAN NOT NULL DEFAULT FALSE,
    error TEXT,
    updated_at TEXT NOT NULL
);
INSERT INTO sync_cutover(singleton,updated_at) VALUES(TRUE, CURRENT_TIMESTAMP::text);

CREATE TABLE sync_cutover_items (
    operation_id TEXT PRIMARY KEY REFERENCES operations(id),
    verified BOOLEAN NOT NULL DEFAULT FALSE,
    error TEXT,
    next_attempt_at TEXT NOT NULL DEFAULT ''
);
INSERT INTO sync_cutover_items(operation_id)
SELECT DISTINCT o.id FROM operations o
WHERE (o.source='peer'
    OR EXISTS(SELECT 1 FROM pending_peer_ops p WHERE p.operation_id=o.id)
    OR EXISTS(SELECT 1 FROM pending_peer_events p WHERE p.operation_id=o.id))
AND (o.status IN ('queued','waiting_maintenance','running','partial','recovery_required')
    OR (o.status IN ('failed','cancelled') AND NOT o.recovery_resolved AND EXISTS(
        SELECT 1 FROM operation_items i WHERE i.operation_id=o.id
        AND (i.journal_json IS NOT NULL OR i.progress_json IS NOT NULL))));

-- Fence the old executor before any new process can claim its unfinished requests.
UPDATE operations SET status=CASE WHEN status='running' THEN status ELSE 'cancelled' END,
    cancel_requested=TRUE,
    finished_at=CASE WHEN status='running' THEN finished_at ELSE COALESCE(finished_at,CURRENT_TIMESTAMP::text) END
WHERE id IN (SELECT operation_id FROM sync_cutover_items)
AND status IN ('queued','waiting_maintenance','running');
UPDATE operations SET cancel_requested=TRUE
WHERE id IN (SELECT operation_id FROM sync_cutover_items);

DROP FUNCTION ism_operation_update() CASCADE;
DROP FUNCTION ism_share_membership_changed() CASCADE;
DROP FUNCTION ism_peer_delete() CASCADE;
DROP FUNCTION ism_transfer_change() CASCADE;
DROP FUNCTION ism_pending_op_change() CASCADE;
DROP FUNCTION ism_pending_event_change() CASCADE;
DROP FUNCTION ism_pending_op_retry() CASCADE;
DROP FUNCTION ism_recovery_change() CASCADE;
DROP FUNCTION ism_conflict_insert() CASCADE;
DROP FUNCTION ism_conflict_update() CASCADE;
DROP FUNCTION ism_outgoing_sync_revision() CASCADE;
DROP FUNCTION ism_touch_change(TEXT,TEXT);

-- This schema is an inactive diagnostic archive, never a source of new sync work.
CREATE SCHEMA sync_archive;
DO $$
DECLARE name TEXT;
BEGIN
    FOREACH name IN ARRAY ARRAY[
        'replica_files','transfers','transfer_history','conflicts','event_log',
        'pending_peer_ops','share_backfill_generation','share_backfills','share_scan_failures',
        'sync_runs','sync_byte_samples','sync_changes','outgoing_sync','outgoing_sync_revision',
        'peer_sync_state','peer_event_receipts','peer_inbox','peer_inbox_dependencies',
        'pending_peer_events','peer_backfill_inbox','completed_peer_bookkeeping',
        'sync_recovery','sync_recovery_links','peer_decision_receipts','outgoing_recovery',
        'peer_recovery_state','outgoing_recovery_requests','retained_sources',
        'recovery_version_snapshots','conflict_evidence_jobs'
    ] LOOP
        EXECUTE format('ALTER TABLE %I SET SCHEMA sync_archive',name);
    END LOOP;
END $$;

-- Archived diagnostics must neither prevent configuration removal nor cascade away with it.
DO $$
DECLARE item RECORD;
BEGIN
    FOR item IN
        SELECT c.conrelid::regclass AS relation,c.conname
        FROM pg_constraint c
        JOIN pg_class t ON t.oid=c.conrelid
        JOIN pg_namespace n ON n.oid=t.relnamespace
        WHERE c.contype='f' AND n.nspname='sync_archive'
            AND c.confrelid IN ('public.peers'::regclass,'public.shares'::regclass)
    LOOP
        EXECUTE format('ALTER TABLE %s DROP CONSTRAINT %I',item.relation,item.conname);
    END LOOP;
END $$;

CREATE TABLE sync_archive.background_activity (LIKE background_activity INCLUDING ALL);
WITH old AS (
    DELETE FROM background_activity
    WHERE split_part(task_key,':',1) IN (
        'peer','pull','backfill','share','verify','transfer','recovery',
        'recovery-forward','recovery-request','conflict-evidence'
    ) OR task_key IN (
        SELECT 'operation:' || id FROM operations WHERE source='peer'
    )
    RETURNING *
)
INSERT INTO sync_archive.background_activity SELECT * FROM old;

UPDATE shares SET last_scan_at=NULL;
UPDATE peers SET cursor=0, events_applied=0,status='unknown',last_error=NULL;

CREATE TABLE sync_scans (
    share_id TEXT PRIMARY KEY REFERENCES shares(id) ON DELETE CASCADE,
    generation BIGINT NOT NULL DEFAULT 0,
    ready BOOLEAN NOT NULL DEFAULT FALSE,
    mapping_json TEXT,
    epoch TEXT NOT NULL DEFAULT '',
    error TEXT,
    updated_at TEXT NOT NULL
);
CREATE TABLE sync_files (
    share_id TEXT NOT NULL REFERENCES shares(id) ON DELETE CASCADE,
    rel_path TEXT COLLATE "C" NOT NULL,
    entry_json TEXT NOT NULL CHECK(entry_json IS JSON OBJECT),
    generation BIGINT NOT NULL,
    eligible BOOLEAN NOT NULL DEFAULT TRUE,
    PRIMARY KEY(share_id,rel_path)
);
CREATE TABLE sync_cursors (
    peer_id TEXT NOT NULL REFERENCES peers(id) ON DELETE CASCADE,
    share_id TEXT NOT NULL REFERENCES shares(id) ON DELETE CASCADE,
    generation BIGINT,
    after_path TEXT,
    next_at TEXT NOT NULL,
    error TEXT,
    PRIMARY KEY(peer_id,share_id)
);
CREATE TABLE sync_inventory_versions (
    share_id TEXT NOT NULL REFERENCES shares(id) ON DELETE CASCADE,
    rel_path TEXT COLLATE "C" NOT NULL,
    revision BIGINT NOT NULL,
    valid_until BIGINT,
    entry_json TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    PRIMARY KEY(share_id,rel_path,revision)
);
CREATE TABLE sync_inventory_readers (
    peer_id TEXT NOT NULL REFERENCES peers(id) ON DELETE CASCADE,
    share_id TEXT NOT NULL REFERENCES shares(id) ON DELETE CASCADE,
    generation BIGINT NOT NULL,
    expires_at TEXT NOT NULL,
    PRIMARY KEY(peer_id,share_id)
);
CREATE TABLE sync_work (
    id TEXT PRIMARY KEY,
    peer_id TEXT NOT NULL,
    share_id TEXT NOT NULL,
    rel_path TEXT NOT NULL,
    source_path TEXT NOT NULL,
    desired_json TEXT NOT NULL CHECK(desired_json IS JSON OBJECT),
    expected_json TEXT CHECK(expected_json IS NULL OR expected_json IS JSON OBJECT),
    mapping_json TEXT NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('copy','adopt','delete','mkdir','move','decision')),
    source_local BOOLEAN NOT NULL DEFAULT FALSE,
    depends_on TEXT REFERENCES sync_work(id),
    phase TEXT NOT NULL DEFAULT 'queued'
        CHECK(phase IN ('queued','downloading','staged','publishing','verifying','complete','waiting','decision','superseded')),
    operation_id TEXT UNIQUE REFERENCES operations(id),
    upload_id TEXT UNIQUE REFERENCES uploads(id),
    bytes_done BIGINT NOT NULL DEFAULT 0 CHECK(bytes_done>=0),
    attempts BIGINT NOT NULL DEFAULT 0,
    next_attempt_at TEXT NOT NULL,
    error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    finished_at TEXT
);
CREATE INDEX sync_work_runnable ON sync_work(next_attempt_at,updated_at,id)
    WHERE phase NOT IN ('complete','superseded','decision');
CREATE INDEX sync_work_paths ON sync_work(share_id,rel_path)
    WHERE phase NOT IN ('complete','superseded');
CREATE INDEX sync_work_dependency ON sync_work(depends_on)
    WHERE phase NOT IN ('complete','superseded');
CREATE TABLE sync_recorded_operations (
    operation_id TEXT PRIMARY KEY REFERENCES operations(id),
    recorded_at TEXT NOT NULL
);
